// Kafka classic consumer groups. librdkafka exposes manual assignment but no
// public hook to advertise the NestJS group protocol in JoinGroup.
use crate::{KafkaReplyPartitionAssigner as A, PreviousAssignment, events::DriverEvents};
use rdkafka::{TopicPartitionList, consumer::Consumer};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Error, ErrorKind},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::watch,
    time::{sleep, timeout},
};
type Result<T> = io::Result<T>;
fn invalid() -> Error {
    Error::new(ErrorKind::InvalidData, "invalid Kafka group frame")
}
#[derive(Default)]
struct Frame(Vec<u8>);
impl Frame {
    fn short(&mut self, v: i16) {
        self.0.extend(v.to_be_bytes())
    }
    fn int(&mut self, v: i32) {
        self.0.extend(v.to_be_bytes())
    }
    fn string(&mut self, v: &str) -> Result<()> {
        self.short(v.len().try_into().map_err(|_| invalid())?);
        self.0.extend(v.as_bytes());
        Ok(())
    }
    fn bytes(&mut self, v: &[u8]) {
        self.int(v.len() as i32);
        self.0.extend(v)
    }
}
struct Read<'a>(&'a [u8]);
impl<'a> Read<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (v, tail) = self.0.split_at_checked(n).ok_or_else(invalid)?;
        self.0 = tail;
        Ok(v)
    }
    fn short(&mut self) -> Result<i16> {
        Ok(i16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }
    fn int(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn count(&mut self) -> Result<usize> {
        let n = self.int()? as usize;
        if n > self.0.len() {
            return Err(invalid());
        }
        Ok(n)
    }
    fn string(&mut self) -> Result<String> {
        let n = self.short()? as usize;
        String::from_utf8(self.take(n)?.to_vec()).map_err(|_| invalid())
    }
    fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = self.count()?;
        self.take(n)
    }
    fn check(&mut self) -> Result<()> {
        let code = self.short()?;
        if code == 0 {
            Ok(())
        } else {
            Err(Error::other(format!("Kafka group error {code}")))
        }
    }
}
impl A {
    pub fn protocol(topics: &[String], previous: &PreviousAssignment) -> Result<Vec<u8>> {
        let mut f = Frame::default();
        f.short(Self::VERSION as i16);
        f.int(topics.len() as i32);
        for topic in topics {
            f.string(topic)?
        }
        f.bytes(&Self::userData(previous));
        Ok(f.0)
    }
    pub fn decodeMember(metadata: &[u8]) -> (Vec<String>, PreviousAssignment) {
        fn parse(r: &mut Read<'_>) -> Result<(Vec<String>, PreviousAssignment)> {
            r.short()?;
            let mut topics = vec![];
            for _ in 0..r.count()? {
                topics.push(r.string()?)
            }
            Ok((topics, A::decodePreviousAssignment(r.bytes()?)))
        }
        parse(&mut Read(metadata)).unwrap_or_default()
    }
    fn encodeAssignment(topics: BTreeMap<String, Vec<i32>>) -> Result<Vec<u8>> {
        let mut f = Frame::default();
        f.short(Self::VERSION as i16);
        f.int(topics.len() as i32);
        for (t, parts) in topics {
            f.string(&t)?;
            f.int(parts.len() as i32);
            for p in parts {
                f.int(p)
            }
        }
        f.bytes(&[]);
        Ok(f.0)
    }
    fn decodeAssignment(bytes: &[u8]) -> Result<TopicPartitionList> {
        let mut r = Read(bytes);
        r.short()?;
        let mut list = TopicPartitionList::new();
        for _ in 0..r.count()? {
            let t = r.string()?;
            for _ in 0..r.count()? {
                let p = r.int()?;
                if p < 0 {
                    return Err(invalid());
                }
                list.add_partition(&t, p);
            }
        }
        r.bytes()?;
        Ok(list)
    }
}

#[path = "kafka-security.rs"]
mod security;
pub(crate) use security::Security;
trait Connection: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> Connection for T {}
struct Broker(
    Box<dyn Connection>,
    i32,
    String,
    Option<tokio::time::Instant>,
);

impl Broker {
    async fn request(&mut self, key: i16, version: i16, body: Frame) -> Result<Vec<u8>> {
        self.1 = self.1.wrapping_add(1);
        let mut f = Frame::default();
        f.short(key);
        f.short(version);
        f.int(self.1);
        f.string("nestrs")?;
        f.0.extend(body.0);
        self.0.write_i32(f.0.len() as i32).await?;
        self.0.write_all(&f.0).await?;
        let size = self.0.read_i32().await?;
        if !(4..=16_777_216).contains(&size) || self.0.read_i32().await? != self.1 {
            return Err(invalid());
        }
        let mut bytes = vec![0; (size - 4) as usize];
        self.0.read_exact(&mut bytes).await?;
        Ok(bytes)
    }
    async fn discover(addr: &str, group: &str, security: &Security) -> Result<Self> {
        let mut bootstrap = security.connect(addr).await?;
        let mut req = Frame::default();
        req.string(group)?;
        req.0.push(0);
        let data = bootstrap.request(10, 1, req).await?;
        let mut r = Read(&data);
        r.int()?;
        r.check()?;
        let size = r.short()?;
        if size > 0 {
            r.take(size as usize)?;
        }
        r.int()?;
        let host = r.string()?;
        let port = u16::try_from(r.int()?).map_err(|_| invalid())?;
        security.connect(&format!("{host}:{port}")).await
    }
}

// Fence offset commits with the generation issued by SyncGroup. Manual
// assignment in librdkafka would send generation -1 and lose this guarantee.
#[derive(Clone)]
pub(crate) struct Membership {
    addr: String,
    security: Security,
    group: String,
    member: String,
    generation: i32,
}
impl Membership {
    pub async fn commit(self, offsets: TopicPartitionList) -> Result<()> {
        let mut topics = BTreeMap::<String, Vec<(i32, i64)>>::new();
        for part in offsets.elements() {
            let rdkafka::Offset::Offset(offset) = part.offset() else {
                return Err(invalid());
            };
            if offset < 0 || part.partition() < 0 {
                return Err(invalid());
            }
            topics
                .entry(part.topic().to_owned())
                .or_default()
                .push((part.partition(), offset));
        }
        let mut f = Frame::default();
        f.string(&self.group)?;
        f.int(self.generation);
        f.string(&self.member)?;
        f.0.extend((-1_i64).to_be_bytes());
        f.int(topics.len() as i32);
        for (name, parts) in topics {
            f.string(&name)?;
            f.int(parts.len() as i32);
            for (partition, offset) in parts {
                f.int(partition);
                f.0.extend(offset.to_be_bytes());
                f.short(-1)
            }
        }
        let mut b = self.security.connect(&self.addr).await?;
        let data = b.request(8, 2, f).await?;
        let mut r = Read(&data);
        for _ in 0..r.count()? {
            r.string()?;
            for _ in 0..r.count()? {
                r.int()?;
                r.check()?;
            }
        }
        Ok(())
    }
}
pub(crate) struct Group {
    pub security: Security,
    pub membership: watch::Sender<Option<Membership>>,
    pub brokers: String,
    pub group: String,
    pub topics: Vec<String>,
    pub consumer: Arc<crate::KafkaConsumer>,
    pub events: DriverEvents,
    pub assignments: watch::Sender<PreviousAssignment>,
}
impl Group {
    async fn join(
        &self,
        b: &mut Broker,
        member: &mut String,
        previous: &PreviousAssignment,
    ) -> Result<(i32, TopicPartitionList)> {
        let mut f = Frame::default();
        f.string(&self.group)?;
        f.int(10000);
        f.int(15000);
        f.string(member)?;
        f.string("consumer")?;
        f.int(1);
        f.string(A::NAME)?;
        f.bytes(&A::protocol(&self.topics, previous)?);
        let data = b.request(11, 2, f).await?;
        let mut r = Read(&data);
        r.int()?;
        r.check()?;
        let generation = r.int()?;
        if r.string()? != A::NAME {
            return Err(invalid());
        }
        let leader = r.string()?;
        *member = r.string()?;
        let mut members = BTreeMap::new();
        let mut topics = BTreeSet::new();
        for _ in 0..r.count()? {
            let id = r.string()?;
            let (ts, prev) = A::decodeMember(r.bytes()?);
            topics.extend(ts);
            members.insert(id, prev);
        }
        let mut sync = Frame::default();
        sync.string(&self.group)?;
        sync.int(generation);
        sync.string(member)?;
        if leader == *member {
            let consumer = self.consumer.clone();
            let partitions = tokio::task::spawn_blocking(move || -> Result<Vec<_>> {
                let until = std::time::Instant::now() + Duration::from_secs(5);
                let md = loop {
                    let md = consumer
                        .fetch_metadata(None, Duration::from_secs(2))
                        .map_err(Error::other)?;
                    if topics.iter().all(|name| {
                        md.topics().iter().any(|t| {
                            t.name() == name
                                && !t.partitions().is_empty()
                                && t.partitions().iter().all(|p| p.leader() >= 0)
                        })
                    }) {
                        break md;
                    }
                    if std::time::Instant::now() >= until {
                        return Err(Error::other("Kafka reply topics have no ready leader"));
                    }
                    std::thread::sleep(Duration::from_millis(100));
                };
                topics
                    .into_iter()
                    .map(|name| {
                        let topic = md
                            .topics()
                            .iter()
                            .find(|t| t.name() == name)
                            .ok_or_else(|| Error::other(format!("missing reply topic {name}")))?;
                        Ok((
                            name,
                            topic
                                .partitions()
                                .iter()
                                .map(|p| p.id())
                                .collect::<Vec<i32>>(),
                        ))
                    })
                    .collect()
            })
            .await
            .map_err(Error::other)??;
            let assignment = A::assign(&members, &partitions);
            sync.int(assignment.len() as i32);
            for (id, parts) in assignment {
                sync.string(&id)?;
                sync.bytes(&A::encodeAssignment(parts)?)
            }
        } else {
            sync.int(0)
        }
        let data = b.request(14, 1, sync).await?;
        let mut r = Read(&data);
        r.int()?;
        r.check()?;
        Ok((generation, A::decodeAssignment(r.bytes()?)?))
    }
    async fn session(
        &self,
        b: &mut Broker,
        member: &mut String,
        prev: &mut PreviousAssignment,
    ) -> Result<()> {
        loop {
            self.events.transition("rebalancing", "rebalancing");
            let (generation, list) =
                timeout(Duration::from_secs(22), self.join(b, member, prev)).await??;
            self.consumer.assign(&list).map_err(Error::other)?;
            self.membership.send_replace(Some(Membership {
                addr: b.2.clone(),
                security: self.security.clone(),
                group: self.group.clone(),
                member: member.clone(),
                generation,
            }));
            *prev = A::owned(&list);
            self.assignments.send_replace(prev.clone());
            self.events.connected();
            loop {
                let wake = tokio::time::Instant::now() + Duration::from_secs(1);
                tokio::time::sleep_until(b.3.map_or(wake, |refresh| refresh.min(wake))).await;
                timeout(Duration::from_secs(4), self.security.refresh_if_due(b)).await??;
                let mut f = Frame::default();
                f.string(&self.group)?;
                f.int(generation);
                f.string(member)?;
                let data = timeout(Duration::from_secs(4), b.request(12, 1, f)).await??;
                let mut r = Read(&data);
                r.int()?;
                match r.short()? {
                    0 => {}
                    27 => break,
                    code => return Err(Error::other(format!("Kafka heartbeat {code}"))),
                }
            }
            self.membership.send_replace(None);
            self.assignments.send_replace(Default::default());
        }
    }
    pub async fn run(self, mut stop: watch::Receiver<bool>) {
        let mut prev = PreviousAssignment::new();
        for addr in self.brokers.split(',').cycle() {
            if *stop.borrow() {
                break;
            }
            let mut broker = tokio::select! {_=stop.changed()=>break,result=timeout(Duration::from_secs(3),Broker::discover(addr.trim(),&self.group,&self.security))=>match result{
            Ok(Ok(b))=>b,Ok(Err(e))=>{self.events.failure(e);sleep(Duration::from_millis(250)).await;continue},_=>{self.events.transition("disconnected","disconnect");sleep(Duration::from_millis(250)).await;continue}
            }};
            let mut member = String::new();
            tokio::select! {
            _=stop.changed()=>{
            if !member.is_empty(){let mut f=Frame::default();if f.string(&self.group).is_ok()&&f.string(&member).is_ok(){let _=timeout(Duration::from_secs(2),broker.request(13,1,f)).await;}}
            break
            },
            result=self.session(&mut broker,&mut member,&mut prev)=>{
            self.membership.send_replace(None);self.assignments.send_replace(Default::default());let _=self.consumer.unassign();
            if let Err(err)=result{self.events.failure(err)}
            sleep(Duration::from_millis(250)).await;
            }
            }
        }
    }
}
