from pathlib import Path
if not Path('src/kv-engine/src/lib.rs').is_file() or Path('src/.git').exists():
    raise RuntimeError('Use a disposable git archive extracted into src/')
if 'pub mod p0 {' in Path('src/kv-engine/src/lib.rs').read_text():
    raise RuntimeError('Already instrumented')

def edit(fn,key,add):
    p=Path('src/kv-engine/src/'+fn+'.rs')
    s=p.read_text()
    assert s.count(key)>=1,(fn,key,s.count(key))
    p.write_text(s.replace(key,add,1))
with open('src/kv-engine/src/lib.rs','a') as f:
 f.write("""
#[cfg(feature="bench")]
pub mod p0 {
 use std::{sync::{LazyLock,Arc,atomic::{AtomicU64,Ordering::Relaxed}},time::Instant,task::{Waker,Wake}};
 pub static ZERO: LazyLock<Instant> = LazyLock::new(Instant::now);
 static V: [[AtomicU64; 17]; 6145] = [const {[const { AtomicU64::new(0) }; 17]};6145];
 pub fn mark(t:u64,k:usize,at:Instant){
    if t%8==3 { V[t as usize/8][k].store(at.duration_since(*ZERO).as_nanos() as u64,Relaxed); }
 }
 pub struct WakeStamp(pub u64,pub Waker);
 impl Wake for WakeStamp {
    fn wake(self:Arc<Self>) {mark(self.0,14,Instant::now());self.1.wake_by_ref();}
 }
 pub struct Dump;
 impl Drop for Dump {
    fn drop(&mut self){
        use std::io::Write;
        let mut f=std::io::BufWriter::new(std::fs::File::create("sample.csv").unwrap());
        writeln!(f,"ticket,credit,admit,enqueue,accept,submit,returned,cqe,ready,seal,frontier,frontier_seen,sync,sync_seen,publish,wake,poll,resume").unwrap();
        for (i,r) in V.iter().enumerate(){
            if r.iter().all(|a|a.load(Relaxed)==0){continue}
            write!(f,"{}",8*i+3).unwrap();
            for a in r {write!(f,",{}",a.load(Relaxed)).unwrap();}
            writeln!(f).unwrap();
        }
    }
 }
}
""")
edit('bin/write-perf','fn main() -> Result<()> {','''fn main() -> Result<()> {
    let _ = *kv_engine::p0::ZERO;
    let _dump = kv_engine::p0::Dump;''')
edit('lsm_storage/native_write','            memtable.commit_wal_ticket_async(ticket).await?;\n            #[cfg(test)]\n            self.pause_native_write(NativeWriteStage::Durable, timestamp)', '''            if let Some(t)=ticket {crate::p0::mark(t,0,prep_started);}
            memtable.commit_wal_ticket_async(ticket).await?;
            if let Some(t)=ticket {crate::p0::mark(t,16,std::time::Instant::now());}
            #[cfg(test)]
            self.pause_native_write(NativeWriteStage::Durable, timestamp)''')
p='wal/v8/parallel'
key='profile.record_commit_order_ticket_admitted(plan.commit_ts, ticket);'
edit(p,key,'crate::p0::mark(ticket,1,Instant::now()); '+key)
key='let old = state.protocol.async_waiters.insert(key, waker);'
edit(p,key,'''let t=this.ticket_end-1;
        let waker=if t%8==3 { task::Waker::from(Arc::new(crate::p0::WakeStamp(t,waker))) }else{waker};
        '''+key)
key='let retry_notify = WorkerRetryNotifyGuard(&this.coordinator.inner);'
edit(p,key,'''if this.id.is_some(){crate::p0::mark(this.ticket_end-1,15,Instant::now());}
        '''+key)
p='wal/parallel/worker'
key='fn enqueue(&mut self, group: WriteGroup<B>) -> Result<GroupId, WorkerError> {'
edit(p,key,key+'\n        for t in group.tickets.clone(){crate::p0::mark(t,3,Instant::now());}')
key='pub(crate) fn enqueue_group_without_wake(&self, group: WriteGroup<B>) -> Result<u64> {'
edit(p,key,key+'\n        for t in group.tickets.clone(){crate::p0::mark(t,2,Instant::now());}')
key='fn data_sqe_buffer_count(&self, request_id: RequestId) -> usize {'
edit(p,key,'''fn p0(&self,id:RequestId,k:usize,at:Instant){
        let ids=self.coalesced_sqes.get(&id).map_or(std::slice::from_ref(&id),|v|v.members.as_slice());
        for j in ids {
            let g=&self.groups[&self.writes[j].group_id];
            for t in g.tickets.clone(){crate::p0::mark(t,k,at);}
        }
    }
    '''+key)
key='let buffers = core.data_sqe_buffer_count(RequestId(tag.token));'
edit(p,key,'''if let Some((a,b))=submit_window{
                    core.p0(RequestId(tag.token),4,a);
                    core.p0(RequestId(tag.token),5,b);
                    }
                    '''+key)
key='let expected_write_len = core.data_sqe_expected_write_len(request_id);'
edit(p,key,key+'\n                    core.p0(request_id,6,Instant::now());')
key='slots[idx] = Some((ticket, ready_now, payload.producer_inputs_ready_at));'
edit('wal/v8/worker_durability',key,key+'\n                crate::p0::mark(ticket,7,ready_now);')
key='let t4_at = cycle_trace.t4_frontier_cqe_observed_at;'
edit('wal/v8/leader',key,key+'''
                    for t in first_ticket..ticket_end {
                        if t%8==3 {
                            for (k,ts) in [t2_at,t3_at,t4_at,t5_at,t6_at,Some(t7_at)].into_iter().enumerate(){
                                if let Some(at)=ts {crate::p0::mark(t,8+k,at);}
                            }
                        }
                    }''')
