#include "internal.h"
#include <assert.h>
#include <dirent.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#define OK(x) do { rs_result rc_=(x); if (rc_) { \
    fprintf(stderr,"%s:%d: %s returned %d\n",__FILE__,__LINE__,#x,rc_); abort(); } } while (0)

static void check(rs_store *s,uint64_t id,const char *v) {
    char p[64];
    size_t n=sizeof p;
    if (!v) { assert(rs_get(s,id,p,&n,NULL)==RS_NOT_FOUND); return; }
    OK(rs_get(s,id,p,&n,NULL));
    assert(n==strlen(v) && !memcmp(p,v,n));
}

static void transactions(void) {
    rs_store *s,*other;
    rs_batch *a,*b;
    uint64_t x,y,z,seq;
    OK(rs_create("db",&s));
    assert(rs_open("db",&other)==RS_BUSY);
    OK(rs_begin(s,&a));
    OK(rs_allocate(a,&x));
    OK(rs_allocate(a,&y));
    OK(rs_put(a,x,"before",6));
    OK(rs_put(a,y,NULL,0));
    check(s,x,NULL);
    assert(rs_close(s)==RS_BUSY);
    OK(rs_begin(s,&b));
    OK(rs_allocate(b,&z));
    unsigned char *data=malloc(RIDSTORE_MAX_RECORD_SIZE);
    assert(data);
    memset(data,0x55,RIDSTORE_MAX_RECORD_SIZE);
    assert(rs_put(b,z,data,RIDSTORE_MAX_RECORD_SIZE+1)==RS_LIMIT);
    OK(rs_put(b,z,data,RIDSTORE_MAX_RECORD_SIZE));
    if (RIDSTORE_SEGMENT_SIZE==352) assert(s->end==352);
    OK(rs_commit(b,&seq));
    assert(seq==1);
    check(s,x,NULL);
    OK(rs_put(a,x,"after",5));
    OK(rs_commit(a,&seq));
    assert(seq==2);
    OK(rs_close(s));
    OK(rs_open("db",&s));
    check(s,x,"after");
    check(s,y,"");
    size_t n=0;
    assert(rs_get(s,z,NULL,&n,NULL)==RS_SMALL && n==RIDSTORE_MAX_RECORD_SIZE);
    memset(data,0,n);
    OK(rs_get(s,z,data,&n,NULL));
    for (size_t i=0;i<n;i++) assert(data[i]==0x55);
    free(data);
    rs_token t;
    char buf[8];
    n=sizeof buf;
    OK(rs_get(s,x,buf,&n,&t));
    OK(rs_begin(s,&a));
    OK(rs_put(a,x,"stale",5));
    OK(rs_expect(a,x,&t));
    OK(rs_delete(a,y));
    OK(rs_begin(s,&b));
    OK(rs_put(b,x,"winner",6));
    OK(rs_commit(b,&seq));
    assert(seq==3);
    assert(rs_commit(a,NULL)==RS_CONFLICT);
    OK(rs_begin(s,&a));
    OK(rs_delete(a,x));
    OK(rs_abort(a));
    OK(rs_begin(s,&b));
    OK(rs_delete(b,z));
    OK(rs_commit(b,&seq));
    assert(seq==4);
    OK(rs_close(s));
    OK(rs_open("db",&s));
    check(s,x,"winner");
    check(s,y,"");
    check(s,z,NULL);
    OK(rs_begin(s,&a));
    assert(rs_put(a,z,"x",1)==RS_NOT_FOUND);
    OK(rs_abort(a));
    OK(rs_close(s));
}

static void crash(void) {
    pid_t pid=fork();
    assert(pid>=0);
    if (!pid) {
        rs_store *s;
        rs_batch *a,*b;
        uint64_t x,y;
        OK(rs_create("crash",&s));
        OK(rs_begin(s,&a));
        OK(rs_allocate(a,&x));
        OK(rs_put(a,x,"orphan",6));
        OK(rs_begin(s,&b));
        OK(rs_allocate(b,&y));
        OK(rs_put(b,y,"yes",3));
        OK(rs_commit(b,NULL));
        _exit(0);
    }
    int status;
    assert(waitpid(pid,&status,0)==pid && WIFEXITED(status) && !WEXITSTATUS(status));
    rs_store *s;
    OK(rs_open("crash",&s));
    check(s,1,NULL);
    check(s,2,"yes");
    rs_batch *b;
    uint64_t id;
    OK(rs_begin(s,&b));
    OK(rs_allocate(b,&id));
    assert(id>2);
    OK(rs_abort(b));
    OK(rs_close(s));
}

static void integrity(void) {
    rs_store *s;
    rs_batch *b;
    uint64_t id;
    OK(rs_create("bad",&s));
    OK(rs_begin(s,&b));
    OK(rs_allocate(b,&id));
    OK(rs_put(b,id,"X",1));
    OK(rs_commit(b,NULL));
    uint32_t end=s->end;
    assert(pwrite(s->fd,"tail",4,end)==4);
    OK(rs_close(s));
    OK(rs_open("bad",&s));
    assert(s->end==end);
    struct stat st;
    assert(!fstat(s->fd,&st) && st.st_size==end);
    check(s,id,"X");
    /* Two Reserve records precede the first Put. */
    assert(pwrite(s->fd,"Y",1,64+32+32+32)==1);
    OK(rs_close(s));
    assert(rs_open("bad",&s)==RS_CORRUPT);
}

static void limits(void) {
    if (RIDSTORE_MAX_BATCH_MUTATIONS>8) return;
    rs_store *s;
    rs_batch *b;
    uint64_t id;
    OK(rs_create("limits",&s));
    OK(rs_begin(s,&b));
    for (int i=0;i<8;i++) {
        OK(rs_allocate(b,&id));
        OK(rs_put(b,id,"a",1));
    }
    assert(rs_allocate(b,&id)==RS_LIMIT);
    OK(rs_put(b,1,"b",1));
    OK(rs_commit(b,NULL));
    OK(rs_close(s));
    OK(rs_open("limits",&s));
    check(s,1,"b");
    for (int i=2;i<=8;i++) check(s,i,"a");
    OK(rs_close(s));
}

static void cleanup(const char *path) {
    DIR *d=opendir(path);
    if (!d) return;
    struct dirent *ent;
    while ((ent=readdir(d))) {
        if (ent->d_name[0]=='.') continue;
        assert(!unlinkat(dirfd(d),ent->d_name,0));
    }
    closedir(d);
    assert(!rmdir(path));
}
int main(void) {
    assert(crc("123456789",9)==0xe3069283);
    char path[]="/tmp/ridstore-test-XXXXXX";
    assert(mkdtemp(path) && !chdir(path));
    transactions();
    crash();
    integrity();
    limits();
    cleanup("db");
    cleanup("crash");
    cleanup("bad");
    cleanup("limits");
    assert(!chdir("/") && !rmdir(path));
    printf("PASS (segment=%u)\n",(unsigned)RIDSTORE_SEGMENT_SIZE);
}
