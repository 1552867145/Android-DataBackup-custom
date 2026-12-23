#include <jni.h>
#include <climits>
#include <sys/stat.h>
#include "disk_usage.h"

extern "C" JNIEXPORT jlong JNICALL
Java_com_xayah_libnative_NativeLib_calculateSize(JNIEnv *env, jobject, jstring path) {
    if (path == nullptr) {
        return 0;
    }
    const char *p_path = env->GetStringUTFChars(path, nullptr);
    if (p_path == nullptr) {
        return 0;
    }
    uint64_t result = NativeNS::calculate_disk_usage(p_path);
    env->ReleaseStringUTFChars(path, p_path);
    return static_cast<jlong>(result);
}

extern "C" JNIEXPORT jintArray JNICALL
Java_com_xayah_libnative_NativeLib_getUidGid(JNIEnv *env, jobject, jstring path) {
    struct stat file_stat{};
    jintArray result = env->NewIntArray(2); // result[0] - uid, result[1] - gid
    jint *p_result = env->GetIntArrayElements(result, nullptr);
    const char *p_path = path != nullptr ? env->GetStringUTFChars(path, nullptr) : nullptr;
    if (p_path == nullptr || stat(p_path, &file_stat) == -1) {
        p_result[0] = UINT_MAX;
        p_result[1] = UINT_MAX;
    } else {
        p_result[0] = (int) file_stat.st_uid;
        p_result[1] = (int) file_stat.st_gid;
    }
    if (p_path != nullptr) {
        env->ReleaseStringUTFChars(path, p_path);
    }
    env->ReleaseIntArrayElements(result, p_result, 0);
    return result;
}
