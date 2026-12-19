package com.xayah.core.network.client

import okhttp3.HttpUrl.Companion.toHttpUrl
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.IOException
import java.io.InputStream

class WebDavMaintenanceXmlTest {
    private val directory = "https://example.test/dav/backup/".toHttpUrl()
    private fun prop(href: String, collection: Boolean = false, size: String? = "3", status: Int = 200): String {
        val type = if (collection) "<d:collection/>" else ""
        val length = size?.let { "<d:getcontentlength>$it</d:getcontentlength>" }.orEmpty()
        return "<d:response><d:href>$href</d:href><d:propstat><d:prop>" +
            "<d:resourcetype>$type</d:resourcetype>$length</d:prop>" +
            "<d:status>HTTP/1.1 $status Test</d:status></d:propstat></d:response>"
    }
    private fun self() = prop("/dav/backup/", true, null).replace("</d:response>",
        "<d:propstat><d:prop><d:getcontentlength/><d:getetag/></d:prop>" +
            "<d:status>HTTP/1.1 404 Not Found</d:status></d:propstat></d:response>")
    private fun xml(vararg responses: String) = "<?xml version=\"1.0\" encoding=\"utf-8\"?>" +
        "<d:multistatus xmlns:d=\"DAV:\">${responses.joinToString("")}</d:multistatus>"
    private fun parse(value: String, length: Long = value.toByteArray().size.toLong()) =
        WebDavMaintenanceXml.parse(value.byteInputStream(), length, directory)
    private fun rejects(value: String) { assertThrows(IOException::class.java) { parse(value) } }

    @Test fun completeDavListingKeepsZeroLengthFilesAndUnicodeNames() {
        val result = parse(xml(self(), prop("/dav/backup/a.json", size = "0"), prop("/dav/backup/%E6%B5%8B%E8%AF%95.json")))
        assertEquals(listOf("a.json", "测试.json"), result.map { it.name })
        assertEquals(0L, result.first().size)
        assertFalse(result.first().isDirectory)
    }

    @Test fun directoryOptionalSizeAndEtag404AreAllowed() {
        val result = parse(xml(self(), prop("/dav/backup/sub/", true, null)))
        assertEquals(-1L, result.single().size)
        assertTrue(result.single().isDirectory)
    }

    @Test fun nonDavRootAndRequiredPropertyNamespacesAreRejected() {
        rejects(xml(self()).replace("xmlns:d=\"DAV:\"", "xmlns:d=\"urn:wrong\""))
        rejects(xml(self(), prop("/dav/backup/a.json")).replace("<d:getcontentlength>3", "<d:getcontentlength xmlns:d=\"urn:wrong\">3"))
    }

    @Test fun responseAndRequiredPropertyFailuresAreRejected() {
        rejects(xml(self(), prop("/dav/backup/a.json", status = 500)))
        rejects(xml(self(), prop("/dav/backup/a.json").replace("</d:href>", "</d:href><d:status>HTTP/1.1 403 Forbidden</d:status>")))
        rejects(xml(self(), prop("/dav/backup/a.json").replace("HTTP/1.1 200 Test", "200")))
    }

    @Test fun fileSize404AndMissingSizeAreRejected() {
        rejects(xml(self(), prop("/dav/backup/a.json", size = null)))
        val file = prop("/dav/backup/a.json", size = null).replace("</d:response>",
            "<d:propstat><d:prop><d:getcontentlength/></d:prop><d:status>HTTP/1.1 404 Missing</d:status></d:propstat></d:response>")
        rejects(xml(self(), file))
    }

    @Test fun negativeMalformedAndOverflowingSizesAreRejected() {
        listOf("-1", "abc", "9223372036854775808").forEach { rejects(xml(self(), prop("/dav/backup/a.json", size = it))) }
    }

    @Test fun optionalServerFailureIsNotHiddenAsPartialSuccess() {
        val file = prop("/dav/backup/a.json").replace("</d:response>",
            "<d:propstat><d:prop><d:getetag/></d:prop><d:status>HTTP/1.1 500 Failed</d:status></d:propstat></d:response>")
        rejects(xml(self(), file))
    }

    @Test fun duplicatePropertiesAndStatusesAreRejected() {
        rejects(xml(self(), prop("/dav/backup/a.json").replace("</d:prop>", "<d:getcontentlength>3</d:getcontentlength></d:prop>")))
        rejects(xml(self(), prop("/dav/backup/a.json").replace("</d:status>", "</d:status><d:status>HTTP/1.1 200 Again</d:status>")))
    }

    @Test fun missingDuplicateAndFileSelfResponsesAreRejected() {
        rejects(xml(prop("/dav/backup/a.json")))
        rejects(xml(self(), self()))
        rejects(xml(prop("/dav/backup/")))
    }

    @Test fun duplicateDecodedChildNamesAreRejected() {
        rejects(xml(self(), prop("/dav/backup/a.json"), prop("/dav/backup/%61.json")))
    }

    @Test fun outOfScopeOriginsNestedChildrenAndQueriesAreRejected() {
        listOf("https://other.test/dav/backup/a.json", "/dav/else/a.json", "/dav/backup/sub/a.json",
            "/dav/backup/a.json?page=2", "/dav/backup/a.json#fragment").forEach { rejects(xml(self(), prop(it))) }
    }

    @Test fun dotTraversalAndEncodedSeparatorsAreRejected() {
        listOf("./a.json", "/dav/backup/%2e/a.json", "/dav/backup/a%2fb.json", "/dav/backup/a%5cb.json",
            "/dav/backup/%00.json", "/dav/backup//a.json").forEach { rejects(xml(self(), prop(it))) }
    }

    @Test fun trailingSlashDoesNotTurnAFileIntoADirectory() { rejects(xml(self(), prop("/dav/backup/a.json/"))) }

    @Test fun truncatedXmlTrailingDocumentsAndMissingControlFieldsAreRejected() {
        rejects(xml(self()).dropLast(5))
        rejects(xml(self()) + "<extra/>")
        rejects(xml(self()).replace("<d:href>/dav/backup/</d:href>", ""))
        rejects(xml(self()).replace("<d:status>HTTP/1.1 200 Test</d:status>", ""))
    }

    @Test fun doctypeAndPaginationMarkersAreRejected() {
        rejects("<!DOCTYPE d:multistatus [<!ENTITY leak SYSTEM 'file:///tmp/secret'>]>" + xml(self()))
        rejects(xml(self()).replace("</d:multistatus>", "<d:next-page>2</d:next-page></d:multistatus>"))
    }

    @Test fun malformedCollectionAndEmptyPropstatAreRejected() {
        rejects(xml(self()).replace("<d:collection/>", "<d:collection>bad</d:collection>"))
        rejects(xml(self()).replace("</d:response>", "<d:propstat><d:prop/><d:status>HTTP/1.1 500 Failed</d:status></d:propstat></d:response>"))
        rejects(xml(self()).replace("HTTP/1.1 200 Test", "HTTP/1.1\n200 Test"))
    }

    @Test fun malformedUtf8CannotBeSilentlyReplaced() {
        val bytes = xml(self()).toByteArray() + byteArrayOf(0xc0.toByte(), 0xaf.toByte())
        assertThrows(IOException::class.java) { WebDavMaintenanceXml.parse(ByteArrayInputStream(bytes), -1, directory) }
    }

    @Test fun contentLengthMustMatchThroughEof() {
        val value = xml(self())
        assertThrows(IOException::class.java) { parse(value, value.toByteArray().size + 1L) }
        assertThrows(IOException::class.java) { parse(value, value.toByteArray().size - 1L) }
        assertTrue(parse(value, -1).isEmpty())
    }

    @Test fun declaredAndStreamingXmlLimitsAbortWithoutReturningEntries() {
        val unreadable = object : InputStream() { override fun read(): Int = throw AssertionError("Should abort before reading oversized XML") }
        assertThrows(IOException::class.java) { WebDavMaintenanceXml.parse(unreadable, 101, directory, 100) }
        assertThrows(IOException::class.java) { WebDavMaintenanceXml.parse(xml(self()).byteInputStream(), -1, directory, 100) }
    }
}
