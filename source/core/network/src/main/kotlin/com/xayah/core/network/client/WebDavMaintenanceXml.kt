package com.xayah.core.network.client

import com.xayah.core.util.SnapshotRemoteStore
import okhttp3.HttpUrl
import org.w3c.dom.Element
import org.w3c.dom.Node
import org.xml.sax.ErrorHandler
import org.xml.sax.InputSource
import org.xml.sax.SAXParseException
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.StringReader
import java.net.URI
import java.nio.ByteBuffer
import java.nio.charset.CodingErrorAction
import javax.xml.parsers.DocumentBuilderFactory

/** Separate from the daily DAV parser: a failed preview yields no usable directory result. */
internal object WebDavMaintenanceXml {
    const val MAX_XML_BYTES = 16L * 1024L * 1024L
    private const val DAV = "DAV:"
    private data class Property(val status: Int, val element: Element)

    fun parse(
        input: InputStream,
        contentLength: Long,
        directory: HttpUrl,
        maxBytes: Long = MAX_XML_BYTES,
    ): List<SnapshotRemoteStore.RemoteEntry> {
        try {
            if (contentLength > maxBytes) throw IOException("Maintenance PROPFIND exceeds XML limit: $contentLength > $maxBytes")
            val bytes = ByteArrayOutputStream()
            val buffer = ByteArray(16 * 1024)
            var count = 0L
            while (true) {
                val read = input.read(buffer)
                if (read < 0) break
                if (read == 0) continue
                count += read
                if (count > maxBytes) throw IOException("Maintenance PROPFIND exceeded XML limit: $maxBytes bytes")
                bytes.write(buffer, 0, read)
            }
            if (contentLength >= 0 && count != contentLength) {
                throw IOException("Maintenance PROPFIND Content-Length mismatch: read=$count expected=$contentLength")
            }
            // Accept UTF-8 only, so the declaration check cannot be bypassed with UTF-16 byte spelling.
            val xml = Charsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes.toByteArray())).toString()
            if (xml.contains("<!DOCTYPE", true) || xml.contains("<!ENTITY", true)) {
                throw IOException("Maintenance PROPFIND contains a forbidden XML declaration")
            }
            val factory = DocumentBuilderFactory.newInstance().apply {
                isNamespaceAware = true
                isExpandEntityReferences = false
                runCatching { setFeature("http://apache.org/xml/features/disallow-doctype-decl", true) }
                runCatching { setFeature("http://xml.org/sax/features/external-general-entities", false) }
                runCatching { setFeature("http://xml.org/sax/features/external-parameter-entities", false) }
            }
            val builder = factory.newDocumentBuilder().apply {
                setEntityResolver { _, _ -> throw IOException("Maintenance XML external entities are forbidden") }
                setErrorHandler(object : ErrorHandler {
                    override fun warning(e: SAXParseException) = Unit
                    override fun error(e: SAXParseException) { throw e }
                    override fun fatalError(e: SAXParseException) { throw e }
                })
            }
            val document = builder.parse(InputSource(StringReader(xml)))
            if (document.doctype != null) throw IOException("Maintenance XML doctype is forbidden")
            val root = document.documentElement ?: throw IOException("Maintenance PROPFIND is empty")
            requireDav(root, "multistatus")
            val target = segments(directory)
            val result = mutableListOf<SnapshotRemoteStore.RemoteEntry>()
            val seen = HashSet<String>()
            var selfSeen = false
            children(root).forEach { response ->
                if (isDav(response, "responsedescription")) return@forEach
                requireDav(response, "response")
                val responseChildren = children(response)
                responseChildren.forEach { child ->
                    if (child.namespaceURI == DAV && child.localName !in setOf("href", "status", "propstat", "responsedescription", "location", "error")) {
                        throw IOException("Maintenance PROPFIND contains an unsupported DAV response element: ${child.tagName}")
                    }
                }
                val href = text(single(responseChildren, "href")).trim()
                if (href.isEmpty()) throw IOException("Maintenance PROPFIND response is missing href")
                responseChildren.filter { isDav(it, "status") }.also { statuses ->
                    if (statuses.size > 1) throw IOException("Maintenance PROPFIND has duplicate response status")
                    statuses.singleOrNull()?.let { if (status(it) !in 200..299) throw IOException("Maintenance PROPFIND response failed: ${text(it)}") }
                }
                val properties = properties(responseChildren)
                val resource = properties["resourcetype"] ?: throw IOException("Maintenance PROPFIND is missing resourcetype: $href")
                if (resource.status !in 200..299) throw IOException("Maintenance resourcetype failed: $href HTTP ${resource.status}")
                val kinds = children(resource.element)
                kinds.forEach {
                    requireDav(it, "collection")
                    if (children(it).isNotEmpty()) throw IOException("Maintenance DAV collection contains nested elements: $href")
                }
                if (kinds.size > 1) throw IOException("Maintenance PROPFIND has duplicate collection: $href")
                val isDirectory = kinds.isNotEmpty()
                val length = properties["getcontentlength"]
                val size = if (isDirectory && (length == null || length.status == 404)) -1L else {
                    if (length == null || length.status !in 200..299) throw IOException("Maintenance file size is missing or failed: $href")
                    val token = text(length.element).trim()
                    if (!token.matches(Regex("[0-9]+"))) throw IOException("Maintenance file size is invalid: $href")
                    token.toLongOrNull() ?: throw IOException("Maintenance file size overflows: $href")
                }
                properties.forEach { (name, property) ->
                    if (name != "getcontentlength" && name != "resourcetype" && property.status !in 200..299 && property.status != 404) {
                        throw IOException("Maintenance optional property failed: $href $name HTTP ${property.status}")
                    }
                }
                val resolved = resolve(directory, href)
                val childSegments = segments(resolved)
                if (childSegments == target) {
                    if (selfSeen || !isDirectory) throw IOException("Maintenance directory self response is duplicate or not a collection: $href")
                    selfSeen = true
                } else {
                    if (childSegments.size != target.size + 1 || childSegments.take(target.size) != target) {
                        throw IOException("Maintenance PROPFIND href is outside Depth:1 scope: $href")
                    }
                    val name = childSegments.last()
                    if (!seen.add(name)) throw IOException("Maintenance PROPFIND contains a duplicate child: $name")
                    if (!isDirectory && resolved.encodedPath.endsWith('/')) throw IOException("Maintenance file href names a directory: $href")
                    result += SnapshotRemoteStore.RemoteEntry(name, if (isDirectory) -1L else size, isDirectory)
                }
            }
            if (!selfSeen) throw IOException("Maintenance PROPFIND is missing its directory self response")
            return result.sortedBy { it.name }
        } catch (error: IOException) {
            throw error
        } catch (error: Exception) {
            throw IOException("Invalid maintenance PROPFIND XML: ${error.message}", error)
        }
    }

    private fun properties(response: List<Element>): Map<String, Property> {
        val propstats = response.filter { isDav(it, "propstat") }
        if (propstats.isEmpty()) throw IOException("Maintenance PROPFIND response is missing propstat")
        val properties = LinkedHashMap<String, Property>()
        propstats.forEach { propstat ->
            val fields = children(propstat)
            fields.forEach { child ->
                if (child.namespaceURI != DAV || child.localName !in setOf("prop", "status", "responsedescription")) {
                    throw IOException("Maintenance PROPFIND has an unsupported propstat element: ${child.tagName}")
                }
            }
            val code = status(single(fields, "status"))
            val prop = single(fields, "prop")
            val members = children(prop)
            if (members.isEmpty()) throw IOException("Maintenance PROPFIND propstat has no properties")
            members.forEach { child ->
                if (child.namespaceURI != DAV) throw IOException("Maintenance PROPFIND property is outside DAV namespace: ${child.tagName}")
                val name = child.localName ?: throw IOException("Maintenance PROPFIND property has no local name")
                if (properties.put(name, Property(code, child)) != null) {
                    throw IOException("Maintenance PROPFIND has a duplicate property: $name")
                }
            }
        }
        return properties
    }

    private fun status(element: Element): Int {
        val value = text(element).trim()
        val match = Regex("HTTP/(?:1\\.[01]|2(?:\\.0)?)[ \\t]+([0-9]{3})(?:[ \\t]+[^\\r\\n]*)?").matchEntire(value)
            ?: throw IOException("Maintenance PROPFIND has an invalid HTTP status: $value")
        return match.groupValues[1].toInt()
    }

    private fun resolve(base: HttpUrl, href: String): HttpUrl {
        val raw = try { URI(href) } catch (error: Exception) { throw IOException("Maintenance PROPFIND has an invalid href: $href", error) }
        if (raw.rawQuery != null || raw.rawFragment != null) throw IOException("Maintenance href contains a query or fragment: $href")
        raw.rawPath.orEmpty().trim('/').split('/').filter { it.isNotEmpty() }.forEach { segment ->
            val dots = segment.replace(Regex("%2e", RegexOption.IGNORE_CASE), ".")
            if (dots == "." || dots == "..") throw IOException("Maintenance href contains dot traversal: $href")
        }
        val resolved = base.resolve(href) ?: throw IOException("Maintenance PROPFIND has an invalid href: $href")
        if (resolved.scheme != base.scheme || resolved.host != base.host || resolved.port != base.port ||
            resolved.username != base.username || resolved.password != base.password || resolved.query != null || resolved.fragment != null) {
            throw IOException("Maintenance PROPFIND href has a different origin: $href")
        }
        return resolved
    }

    private fun segments(url: HttpUrl): List<String> {
        val parts = url.pathSegments.let { if (it.lastOrNull() == "") it.dropLast(1) else it }
        if (parts.any { it.isEmpty() || it == "." || it == ".." || it.any { c -> c == '/' || c == '\\' || c.code < 32 || c.code == 127 } }) {
            throw IOException("Maintenance PROPFIND href has an unsafe path: $url")
        }
        return parts
    }

    private fun isDav(element: Element, name: String) = element.namespaceURI == DAV && element.localName == name
    private fun requireDav(element: Element, name: String) {
        if (!isDav(element, name)) throw IOException("Maintenance PROPFIND expected DAV:$name, got ${element.tagName}")
    }

    private fun single(elements: List<Element>, name: String): Element = elements.filter { isDav(it, name) }
        .singleOrNull() ?: throw IOException("Maintenance PROPFIND requires exactly one DAV:$name")

    private fun children(element: Element): List<Element> {
        val result = mutableListOf<Element>()
        val nodes = element.childNodes
        for (index in 0 until nodes.length) {
            val node = nodes.item(index)
            when (node.nodeType) {
                Node.ELEMENT_NODE -> result += node as Element
                Node.TEXT_NODE, Node.CDATA_SECTION_NODE -> if (!node.nodeValue.orEmpty().isBlank()) {
                    throw IOException("Maintenance PROPFIND contains unexpected element text: ${element.tagName}")
                }
                Node.COMMENT_NODE, Node.PROCESSING_INSTRUCTION_NODE -> Unit
                else -> throw IOException("Maintenance PROPFIND contains an unsupported XML node")
            }
        }
        return result
    }

    private fun text(element: Element): String {
        if ((0 until element.childNodes.length).any { element.childNodes.item(it).nodeType == Node.ELEMENT_NODE }) {
            throw IOException("Maintenance PROPFIND text contains nested elements: ${element.tagName}")
        }
        return element.textContent.orEmpty()
    }
}
