# zstd-jni native code (libzstd-jni-*.so) accesses fields such as srcPos, dstPos,
# consumed, produced, nativePtr and classes such as ZstdFrameProgression via JNI
# GetFieldID / FindClass. The upstream AAR bundles no consumer ProGuard rules, so
# R8 must keep all com.github.luben.zstd classes and members intact.
-keep class com.github.luben.zstd.** { *; }
-dontwarn com.github.luben.zstd.**
