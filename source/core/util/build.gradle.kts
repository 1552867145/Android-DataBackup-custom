plugins {
    alias(libs.plugins.library.common)
    alias(libs.plugins.library.hilt)
    alias(libs.plugins.library.test)
}

android {
    namespace = "com.xayah.core.util"

    defaultConfig {
        consumerProguardFiles("consumer-rules.pro")
    }
}

dependencies {
    // Core
    implementation(project(":core:common"))
    implementation(project(":core:datastore"))
    implementation(project(":core:model"))

    // Compose Navigation
    implementation(libs.androidx.navigation.compose)

    // Gson
    implementation(libs.gson)

    // libsu
    implementation(libs.libsu.core)

    // zip4j
    implementation(libs.zip4j)

    // Apache commons codec
    implementation(libs.apache.commons.codec)

    // Work manager
    implementation(libs.androidx.work.runtime.ktx)

    // Zstandard compression for snapshot manifests
    implementation("com.github.luben:zstd-jni:1.5.6-4@aar")
    testImplementation("com.github.luben:zstd-jni:1.5.6-4")
}
