#include <jni.h>
#include <stdio.h>
#include "collective.h"
JNIEXPORT jstring JNICALL Java_org_apache_spark_shuffle_top_TopCollectiveNative_run
(JNIEnv *env,jclass cls,jstring config,jint rank,jlong epoch,jstring input,jstring output) {
    (void)cls;
    const char *configuration=(*env)->GetStringUTFChars(env,config,NULL);if(!configuration)return NULL;
    const char *source=(*env)->GetStringUTFChars(env,input,NULL);
    const char *destination=source?(*env)->GetStringUTFChars(env,output,NULL):NULL;
    top_collective_config_t cfg;top_collective_metrics_t metrics;
    int failed=!source||!destination||rank<0||epoch<0||top_collective_config_load(configuration,&cfg);
    if(!failed)failed=top_collective_run(&cfg,(unsigned)rank,(uint64_t)epoch,source,destination,&metrics);
    (*env)->ReleaseStringUTFChars(env,config,configuration);
    if(source)(*env)->ReleaseStringUTFChars(env,input,source);
    if(destination)(*env)->ReleaseStringUTFChars(env,output,destination);
    if(failed){if(!(*env)->ExceptionCheck(env))(*env)->ThrowNew(env,(*env)->FindClass(env,"java/lang/IllegalStateException"),"Tensor collective failed");return NULL;}
    char report[1024];snprintf(report,sizeof(report),"{\"rank\":%d,\"epoch\":%lld,\"reduction_seconds\":%.9f,\"dissemination_seconds\":%.9f,\"complete_seconds\":%.9f,\"cpu_seconds\":%.9f,\"selected_chunks\":%llu,\"bypass_chunks\":%llu,\"output_chunks\":%llu}",rank,(long long)epoch,metrics.reduction_seconds,metrics.dissemination_seconds,metrics.complete_seconds,metrics.cpu_seconds,(unsigned long long)metrics.selected_chunks,(unsigned long long)metrics.bypass_chunks,(unsigned long long)metrics.output_chunks);
    return (*env)->NewStringUTF(env,report);
}
