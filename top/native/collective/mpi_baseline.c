/* Optional optimized library baseline: one MPI rank per original contributor. */
#include "wire.h"
#include <mpi.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
int main(int argc,char **argv) {
    MPI_Init(&argc,&argv);int rank,size;MPI_Comm_rank(MPI_COMM_WORLD,&rank);MPI_Comm_size(MPI_COMM_WORLD,&size);
    top_collective_config_t cfg;
    if(argc!=4 || top_collective_config_load(argv[1],&cfg) || (uint64_t)size!=(uint64_t)cfg.tensor.ranks*cfg.tensor.contributors || cfg.tensor.elements>INT_MAX)MPI_Abort(MPI_COMM_WORLD,2);
    top_tensor_desc_t *d=&cfg.tensor;size_t width=top_tensor_width(d->dtype),bytes=(size_t)d->elements*width;
    void *input=malloc(bytes),*output=malloc(bytes);if(!input||!output)MPI_Abort(MPI_COMM_WORLD,3);
    char path[4096];snprintf(path,sizeof(path),"%s.%u.bin",argv[2],(unsigned)rank/d->contributors);
    FILE *file=fopen(path,"rb");if(!file)MPI_Abort(MPI_COMM_WORLD,4);
    if(fseeko(file,(off_t)((unsigned)rank%d->contributors*bytes),SEEK_SET)||fread(input,1,bytes,file)!=bytes||top_tensor_values(d,input,(size_t)d->elements))MPI_Abort(MPI_COMM_WORLD,5);
    fclose(file);MPI_Barrier(MPI_COMM_WORLD);double start=MPI_Wtime();
    MPI_Allreduce(input,output,(int)d->elements,d->dtype==TOP_TENSOR_I64?MPI_INT64_T:MPI_FLOAT,MPI_SUM,MPI_COMM_WORLD);
    double seconds=MPI_Wtime()-start,maximum;MPI_Reduce(&seconds,&maximum,1,MPI_DOUBLE,MPI_MAX,0,MPI_COMM_WORLD);
    snprintf(path,sizeof(path),"%s.%d.bin",argv[3],rank);file=fopen(path,"wb");if(!file||fwrite(output,1,bytes,file)!=bytes||fclose(file))MPI_Abort(MPI_COMM_WORLD,6);
    if(!rank){char version[MPI_MAX_LIBRARY_VERSION_STRING];int length;MPI_Get_library_version(version,&length);printf("MPI ranks=%d dtype=%u allreduce_seconds=%.9f library=%.*s\n",size,d->dtype,maximum,length,version);}
    free(input);free(output);MPI_Finalize();return 0;
}
