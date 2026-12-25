#include "internal.h"
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

typedef struct {
    entry change;
    uint64_t expected;
    bool allocated, changed, conditional;
} mutation;
struct rs_batch {
    rs_store *s;
    uint64_t id;
    size_t count, capacity;
    mutation *items;
};

static void release(rs_store *s) {
    if (s->fd>=0) close(s->fd);
    if (s->dir>=0) close(s->dir);
    free(s->ends);
    free(s->map);
    free(s);
}

static rs_result start(const char *path, rs_store **out, bool create) {
    if (!path || !out) return RS_INVALID;
    *out=NULL;
    rs_store *s=calloc(1,sizeof *s);
    if (!s) return RS_NOMEM;
    s->fd=s->dir=-1;
    rs_result e=RS_OK;
    if (create && mkdir(path,0700)) e=errno==EEXIST?RS_BUSY:RS_IO;
    if (!e) {
        s->dir=open(path,O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC);
        if (s->dir<0) e=RS_IO;
        else if (flock(s->dir,LOCK_EX|LOCK_NB)) e=errno==EWOULDBLOCK?RS_BUSY:RS_IO;
    }
    if (!e) e=log_start(s,create);
    if (e) release(s);
    else *out=s;
    return e;
}
rs_result rs_create(const char *path, rs_store **out) { return start(path,out,true); }
rs_result rs_open(const char *path, rs_store **out) { return start(path,out,false); }
rs_result rs_close(rs_store *s) {
    if (!s) return RS_INVALID;
    if (s->batches) return RS_BUSY;
    release(s);
    return RS_OK;
}

/* Linear probing, zero key denotes an unused slot. Deleted keys keep their slot. */
static entry *find(entry *map, size_t slots, uint64_t id) {
    size_t i=(id*UINT64_C(11400714819323198485)) & (slots-1);
    while (map[i].id && map[i].id!=id) i=(i+1)&(slots-1);
    return map+i;
}
static uint64_t lookup(rs_store *s, uint64_t id) {
    return s->slots?find(s->map,s->slots,id)->addr:0;
}
static rs_result prepare(rs_store *s, size_t extra) {
    size_t cap=s->slots?s->slots:64;
    if (extra>SIZE_MAX-s->used) return RS_LIMIT;
    while (cap/2<s->used+extra) {
        if (cap>SIZE_MAX/2/sizeof(entry)) return RS_LIMIT;
        cap*=2;
    }
    if (cap==s->slots) return RS_OK;
    entry *map=calloc(cap,sizeof *map);
    if (!map) return RS_NOMEM;
    for (size_t i=0;i<s->slots;i++) {
        entry v=s->map[i];
        if (v.id) *find(map,cap,v.id)=v;
    }
    free(s->map);
    s->map=map;
    s->slots=cap;
    return RS_OK;
}
static void publish(rs_store *s, const uint8_t *p, uint32_t n) {
    for (uint32_t i=0;i<n;i+=16) {
        uint64_t id=u64(p+i);
        entry *v=find(s->map,s->slots,id);
        if (!v->id) s->used++;
        *v=(entry){id,u64(p+i+8)};
    }
    s->seq++;
}

rs_result replay_commit(rs_store *s, record r, uint64_t addr, const uint8_t *p) {
    if (r.arg!=s->seq+1) return RS_CORRUPT;
    uint64_t prev=0;
    for (uint32_t i=0;i<r.len;i+=16) {
        uint64_t id=u64(p+i), a=u64(p+i+8);
        if (id<=prev || id>s->rid_high || a>=addr) return RS_CORRUPT;
        prev=id;
        if (a) {
            rs_result e=read_put(s,a,id,r.batch,NULL,NULL);
            if (e) return e;
        }
    }
    rs_result e=prepare(s,r.len/16);
    if (!e) publish(s,p,r.len);
    return e;
}

rs_result rs_get(rs_store *s, uint64_t id, void *buf, size_t *len, rs_token *t) {
    if (!s || !id || !len || (!buf && *len)) return RS_INVALID;
    if (s->failed) return RS_IO;
    uint64_t a=lookup(s,id);
    if (!a) return RS_NOT_FOUND;
    rs_result e=read_put(s,a,id,0,buf,len);
    if (e==RS_CORRUPT || e==RS_IO) s->failed=true;
    if (!e && t) {
        memcpy(t->store,s->uuid,16);
        t->addr=a;
    }
    return e;
}

static rs_result issue(rs_store *s, bool batch, uint64_t *out) {
    if (s->failed) return RS_IO;
    uint64_t *v=batch?&s->bid:&s->rid;
    uint64_t *high=batch?&s->bid_high:&s->rid_high;
    if (*v==*high) {
        if (*high>UINT64_MAX-1024) return RS_LIMIT;
        record r={RESERVE,0,s->rid_high,s->bid_high};
        if (batch) r.arg+=1024;
        else r.batch+=1024;
        rs_result e=append(s,r,NULL,true,NULL);
        if (e) return e;
        *high+=1024;
    }
    *out=++*v;
    return RS_OK;
}

rs_result rs_begin(rs_store *s, rs_batch **out) {
    if (!s || !out) return RS_INVALID;
    *out=NULL;
    rs_batch *b=calloc(1,sizeof *b);
    if (!b) return RS_NOMEM;
    rs_result e=issue(s,true,&b->id);
    if (e) { free(b); return e; }
    b->s=s;
    s->batches++;
    *out=b;
    return RS_OK;
}

static mutation *item(rs_batch *b, uint64_t id) {
    for (size_t i=0;i<b->count;i++)
        if (b->items[i].change.id==id) return b->items+i;
    return NULL;
}
static rs_result reserve_item(rs_batch *b) {
    if (b->count>=b->s->max_changes) return RS_LIMIT;
    if (b->count==b->capacity) {
        size_t n=b->capacity?2*b->capacity:8;
        mutation *p=realloc(b->items,n*sizeof *p);
        if (!p) return RS_NOMEM;
        b->items=p;
        b->capacity=n;
    }
    return RS_OK;
}
rs_result rs_allocate(rs_batch *b, uint64_t *id) {
    if (!b || !id) return RS_INVALID;
    rs_result e=reserve_item(b);
    if (!e) e=issue(b->s,false,id);
    if (!e) b->items[b->count++]=(mutation){.allocated=true,.change.id=*id};
    return e;
}
static rs_result change(rs_batch *b, uint64_t id, const void *data, size_t len, bool del) {
    if (!b || !id || (len && !data)) return RS_INVALID;
    rs_store *s=b->s;
    if (s->failed) return RS_IO;
    if (len>s->max_value) return RS_LIMIT;
    mutation *m=item(b,id);
    if (!m) {
        if (id>s->rid_high || (!del && !lookup(s,id))) return RS_NOT_FOUND;
        rs_result e=reserve_item(b);
        if (e) return e;
    }
    uint64_t a=0;
    if (!del) {
        rs_result e=append(s,(record){PUT,(uint32_t)len,b->id,id},data,false,&a);
        if (e) return e;
    }
    if (!m) {
        m=b->items+b->count++;
        *m=(mutation){.change.id=id};
    }
    m->changed=true;
    m->change.addr=a;
    return RS_OK;
}
rs_result rs_put(rs_batch *b,uint64_t id,const void *p,size_t n) {
    return change(b,id,p,n,false);
}
rs_result rs_delete(rs_batch *b,uint64_t id) { return change(b,id,NULL,0,true); }
rs_result rs_expect(rs_batch *b,uint64_t id,const rs_token *t) {
    if (!b || !id || (t && (!t->addr || memcmp(t->store,b->s->uuid,16)))) return RS_INVALID;
    mutation *m=item(b,id);
    uint64_t a=t?t->addr:0;
    if (!m || !m->changed || (m->conditional && m->expected!=a)) return RS_INVALID;
    m->expected=a;
    m->conditional=true;
    return RS_OK;
}

static void finish(rs_batch *b) {
    b->s->batches--;
    free(b->items);
    free(b);
}
rs_result rs_abort(rs_batch *b) {
    if (!b) return RS_INVALID;
    rs_result e=append(b->s,(record){ABORT,0,b->id,0},NULL,false,NULL);
    finish(b);
    return e;
}
static int compare(const void *a,const void *b) {
    uint64_t x=((const mutation *)a)->change.id, y=((const mutation *)b)->change.id;
    return (x>y)-(x<y);
}
static rs_result commit(rs_batch *b, uint64_t *seq) {
    rs_store *s=b->s;
    if (s->failed) return RS_IO;
    if (s->seq==UINT64_MAX) return RS_LIMIT;
    uint32_t n=0;
    for (size_t i=0;i<b->count;i++) {
        mutation *m=b->items+i;
        if (!m->changed) continue;
        uint64_t old=lookup(s,m->change.id);
        if ((m->conditional && old!=m->expected) ||
            (!m->allocated && m->change.addr && !old)) return RS_CONFLICT;
        n+=16;
    }
    if (!n) return RS_INVALID;
    rs_result e=prepare(s,n/16);
    if (e) return e;
    uint8_t *p=malloc(n);
    if (!p) return RS_NOMEM;
    qsort(b->items,b->count,sizeof *b->items,compare);
    uint32_t pos=0;
    for (size_t i=0;i<b->count;i++) {
        if (!b->items[i].changed) continue;
        set64(p+pos,b->items[i].change.id);
        set64(p+pos+8,b->items[i].change.addr);
        pos+=16;
    }
    e=append(s,(record){COMMIT,n,b->id,s->seq+1},p,true,NULL);
    if (!e) {
        publish(s,p,n);
        if (seq) *seq=s->seq;
    }
    free(p);
    return e;
}
rs_result rs_commit(rs_batch *b, uint64_t *seq) {
    if (!b) return RS_INVALID;
    rs_result e=commit(b,seq);
    finish(b);
    return e;
}
