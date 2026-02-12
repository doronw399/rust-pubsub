use async_trait::async_trait;
use log::{debug, error, info};
use std::any::{Any, TypeId};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Receiver as StdMsgReceiver;
use std::sync::mpsc::Sender as StdMsgSender;
use std::sync::{Arc, RwLock, Weak};
use std::thread::ThreadId;
use tokio::sync::mpsc::Receiver as TokioReceiver;
use tokio::sync::mpsc::Sender as TokioSender;
use tokio::sync::mpsc::WeakSender as TokioWeakSender;

pub type Error = Box<dyn std::error::Error>;

type StdWeakSender<T> = Weak<StdMsgSender<T>>;

pub trait Subscriber: Send {
    fn notify(&mut self, msg: DataMsg);
}

struct ExecMsgSubscribe {
    handle: Handle,
    sub: Box<dyn Subscriber>,
    msg_types: Vec<TypeId>,
}

#[async_trait]
pub trait SubscriberAsync: Send {
    async fn notify(&mut self, msg: DataMsg);
}

struct ExecMsgSubscribeAsync {
    handle: Handle,
    sub: Box<dyn SubscriberAsync>,
    msg_types: Vec<TypeId>,
}

pub type DataMsg = Arc<dyn Any + Send + Sync>;
enum ControlMsg {
    Stop,
    Subscribe(ExecMsgSubscribe),
    SubscribeAsync(ExecMsgSubscribeAsync),
}

enum Message {
    Data(DataMsg),
    Control(ControlMsg),
}

#[derive(Clone)]
enum Sender {
    Std(StdWeakSender<Message>),
    Tokio(TokioWeakSender<Message>),
}

impl Sender {
    fn from_std(sender: &Arc<StdMsgSender<Message>>) -> Sender {
        Sender::Std(Arc::downgrade(sender))
    }
    fn from_tokio(sender: &TokioSender<Message>) -> Sender {
        Sender::Tokio(sender.downgrade())
    }

    fn send_msg(&self, msg: Message) -> Result<(), Error> {
        match self {
            Self::Std(s) => {
                if let Some(inner) = s.upgrade() {
                    inner.send(msg).map_err(|e| Box::new(e) as Error)
                } else {
                    debug!("Std ExecutorBase deleted");
                    Result::Ok(())
                }
            }
            Self::Tokio(s) => {
                if let Some(inner) = s.upgrade() {
                    inner.try_send(msg).map_err(|e| Box::new(e) as Error)
                } else {
                    debug!("Tokio ExecutorBase deleted");
                    Result::Ok(())
                }
            }
        }
    }
    fn send_data(&self, msg: DataMsg) -> Result<(), Error> {
        self.send_msg(Message::Data(msg))
    }
    fn send_control(&self, msg: ControlMsg) -> Result<(), Error> {
        self.send_msg(Message::Control(msg))
    }
}

impl PartialEq for Sender {
    fn eq(&self, rhs: &Self) -> bool {
        match (self, rhs) {
            (Sender::Std(l), Sender::Std(r)) => l.ptr_eq(r),
            (Sender::Tokio(l), Sender::Tokio(r)) => l
                .upgrade()
                .zip(r.upgrade())
                .is_some_and(|(ls, rs)| ls.same_channel(&rs)),
            _ => false,
        }
    }
}

pub struct Router {
    senders: RwLock<BTreeMap<TypeId, Vec<Sender>>>,
}

impl Router {
    pub fn new() -> Arc<Self> {
        let s = Self {
            senders: RwLock::new(BTreeMap::new()),
        };
        Arc::new(s)
    }

    fn subscribe(&self, msg_type: TypeId, sender: Sender) {
        let mut guard = self.senders.write().unwrap();
        let s = guard.entry(msg_type).or_default();
        if !s.contains(&sender) {
            s.push(sender);
        }
    }
    pub fn publish_msg(&self, msg: DataMsg) {
        let msg_type = (*msg).type_id();
        let guard = self.senders.read().unwrap();
        if let Some(senders) = guard.get(&msg_type) {
            for s in senders {
                s.send_data(msg.clone())
                    .unwrap_or_else(|e| error!("Error sending data {}", e))
            }
        }
    }
    pub fn publish<M: 'static + Send + Sync>(&self, msg: M) {
        self.publish_msg(Arc::new(msg))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Handle(u64);

impl Handle {
    fn new() -> Handle {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        Self(COUNTER.fetch_add(1, Ordering::Relaxed))
    }
}

#[derive(Clone)]
pub struct ExecutorProxy {
    sender: Sender,
    router: Weak<Router>,
    mythread: ThreadId,
}

impl ExecutorProxy {
    fn new(sender: Sender, router: Weak<Router>) -> ExecutorProxy {
        Self {
            sender,
            router,
            mythread: std::thread::current().id(),
        }
    }

    pub fn subscribe(
        &self,
        subscriber: Box<dyn Subscriber + Send>,
        msg_types: Vec<TypeId>,
    ) -> Handle {
        assert!(self.mythread == std::thread::current().id());
        if let Some(r) = self.router.upgrade() {
            for t in msg_types.iter() {
                r.subscribe(*t, self.sender.clone());
            }
        }

        let handle = Handle::new();
        self.sender
            .send_control(ControlMsg::Subscribe(ExecMsgSubscribe {
                sub: subscriber,
                handle,
                msg_types,
            }))
            .unwrap_or_else(|_| error!("Error sending AddSubscriber"));
        handle
    }
    pub fn stop(&self) {
        self.sender
            .send_control(ControlMsg::Stop)
            .unwrap_or_else(|_| error!("Error sending Stop"));
    }
}

struct ExecutorBase {
    subscribers: BTreeMap<Handle, Box<dyn Subscriber>>,
    msg_map: BTreeMap<TypeId, Vec<Handle>>,
}

impl ExecutorBase {
    fn new() -> Self {
        ExecutorBase {
            subscribers: BTreeMap::new(),
            msg_map: BTreeMap::new(),
        }
    }

    fn add_subscriber(&mut self, handle: Handle, subscriber: Box<dyn Subscriber>) {
        if let std::collections::btree_map::Entry::Vacant(e) = self.subscribers.entry(handle) {
            e.insert(subscriber);
        } else {
            error!("The Handle already exists")
        }
    }

    fn subscribe(&mut self, msg: ExecMsgSubscribe) {
        self.add_subscriber(msg.handle, msg.sub);
        for t in msg.msg_types {
            self.subscribe_one(t, msg.handle);
        }
    }

    fn subscribe_one(&mut self, msg_type: TypeId, handle: Handle) {
        if !self.subscribers.contains_key(&handle) {
            error!("use of bad handle {:?}", handle);
            return;
        }
        let mapped_handles = self.msg_map.entry(msg_type).or_default();
        mapped_handles.push(handle);
    }

    fn notify(&mut self, msg: DataMsg) {
        let msg_type = (*msg).type_id();
        if let Some(handles) = self.msg_map.get(&msg_type) {
            for handle in handles {
                if let Some(sub) = self.subscribers.get_mut(handle) {
                    sub.notify(msg.clone());
                } else {
                    error!("Missing subscriber. Something went wrong");
                }
            }
        }
    }
}

pub struct SimpleExecutor {
    base: ExecutorBase,
    router: Weak<Router>,
    sender: Arc<StdMsgSender<Message>>,
    receiver: StdMsgReceiver<Message>,
    running: bool,
}

impl SimpleExecutor {
    pub fn new(router: &Arc<Router>) -> Self {
        let (sender, receiver) = std::sync::mpsc::channel::<Message>();
        SimpleExecutor {
            base: ExecutorBase::new(),
            router: Arc::downgrade(router),
            sender: Arc::new(sender),
            receiver,
            running: false,
        }
    }

    pub fn get_proxy(&self) -> ExecutorProxy {
        ExecutorProxy::new(Sender::from_std(&self.sender), self.router.clone())
    }

    pub fn run(&mut self) {
        info!("Simple Executor has started");
        self.running = true;
        while self.running
            && let Ok(msg) = self.receiver.recv()
        {
            match msg {
                Message::Data(dm) => self.base.notify(dm),
                Message::Control(cm) => self.process_internal(cm),
            }
        }
        info!("Simple Executor has stopped");
    }

    fn process_internal(&mut self, msg: ControlMsg) {
        match msg {
            ControlMsg::Stop => self.running = false,
            ControlMsg::Subscribe(m) => {
                self.base.subscribe(m);
            }
            _ => {
                error!("Unexpected Message");
            }
        }
    }
}

#[derive(Clone)]
pub struct ExecutorProxyAsync {
    sender: Sender,
    router: Weak<Router>,
    mythread: ThreadId,
}

impl ExecutorProxyAsync {
    fn new(sender: Sender, router: Weak<Router>) -> Self {
        Self {
            sender,
            router,
            mythread: std::thread::current().id(),
        }
    }

    pub fn subscribe(
        &self,
        subscriber: Box<dyn SubscriberAsync>,
        msg_types: Vec<TypeId>,
    ) -> Handle {
        assert!(self.mythread == std::thread::current().id());
        if let Some(r) = self.router.upgrade() {
            for t in msg_types.iter() {
                r.subscribe(*t, self.sender.clone());
            }
        }

        let handle = Handle::new();
        self.sender
            .send_control(ControlMsg::SubscribeAsync(ExecMsgSubscribeAsync {
                sub: subscriber,
                handle,
                msg_types,
            }))
            .unwrap_or_else(|_| error!("Error sending AddSubscriber"));
        handle
    }
    pub fn stop(&self) {
        self.sender
            .send_control(ControlMsg::Stop)
            .unwrap_or_else(|_| error!("Error sending Stop"));
    }
}

struct ExecutorBaseAsync {
    subscribers: BTreeMap<Handle, Box<dyn SubscriberAsync>>,
    msg_map: BTreeMap<TypeId, Vec<Handle>>,
}

impl ExecutorBaseAsync {
    fn new() -> Self {
        Self {
            subscribers: BTreeMap::new(),
            msg_map: BTreeMap::new(),
        }
    }

    fn add_subscriber(&mut self, handle: Handle, subscriber: Box<dyn SubscriberAsync>) {
        if let std::collections::btree_map::Entry::Vacant(e) = self.subscribers.entry(handle) {
            e.insert(subscriber);
        } else {
            error!("The Handle already exists")
        }
    }

    fn subscribe(&mut self, msg: ExecMsgSubscribeAsync) {
        self.add_subscriber(msg.handle, msg.sub);
        for t in msg.msg_types {
            self.subscribe_one(t, msg.handle);
        }
    }

    fn subscribe_one(&mut self, msg_type: TypeId, handle: Handle) {
        if !self.subscribers.contains_key(&handle) {
            error!("use of bad handle {:?}", handle);
            return;
        }
        let mapped_handles = self.msg_map.entry(msg_type).or_default();
        mapped_handles.push(handle);
    }

    async fn notify(&mut self, msg: DataMsg) {
        let msg_type = (*msg).type_id();
        if let Some(handles) = self.msg_map.get(&msg_type) {
            for handle in handles {
                if let Some(sub) = self.subscribers.get_mut(handle) {
                    sub.notify(msg.clone()).await;
                } else {
                    error!("Missing subscriber. Something went wrong");
                }
            }
        }
    }
}

pub struct TokioExecutor {
    base: ExecutorBaseAsync,
    router: Weak<Router>,
    sender: TokioSender<Message>,
    receiver: TokioReceiver<Message>,
    runtime: Option<tokio::runtime::Runtime>,
    handle: tokio::runtime::Handle,
    running: bool,
}

impl TokioExecutor {
    pub fn new(router: &Arc<Router>) -> Self {
        let (sender, receiver) = tokio::sync::mpsc::channel::<Message>(100);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        TokioExecutor {
            base: ExecutorBaseAsync::new(),
            router: Arc::downgrade(router),
            sender,
            receiver,
            runtime: Some(runtime),
            handle,
            running: false,
        }
    }

    pub fn get_proxy(&self) -> ExecutorProxyAsync {
        ExecutorProxyAsync::new(Sender::from_tokio(&self.sender), self.router.clone())
    }

    pub fn get_runtime_handle(&self) -> &tokio::runtime::Handle {
        &self.handle
    }

    pub fn run(mut self) {
        info!("Tokio Executor has started");
        let local = tokio::task::LocalSet::new();
        self.running = true;
        let rt = self.runtime.take().unwrap();
        rt.block_on(async {
            local
                .run_until(async move {
                    while self.running {
                        if let Some(msg) = self.receiver.recv().await {
                            match msg {
                                Message::Data(dm) => self.base.notify(dm).await,
                                Message::Control(cm) => self.process_internal(cm),
                            }
                        }
                    }
                })
                .await;
        });
        //need to start tokio
        info!("Tokio Executor has stopped");
    }

    fn process_internal(&mut self, msg: ControlMsg) {
        match msg {
            ControlMsg::Stop => self.running = false,
            ControlMsg::SubscribeAsync(m) => {
                self.base.subscribe(m);
            }
            _ => {
                error!("unexpected Message");
            }
        }
    }
}
