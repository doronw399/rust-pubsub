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

#[async_trait]
pub trait SubscriberAsync: Send {
    async fn notify(&mut self, msg: DataMsg);
}

struct ExecMsgSubscribe<S : ?Sized> {
    handle: Handle,
    sub: Box<S>,
    msg_types: Vec<TypeId>,
}

pub type DataMsg = Arc<dyn Any + Send + Sync>;
enum ControlMsg {
    Stop,
    Subscribe(ExecMsgSubscribe<dyn Subscriber>),
    SubscribeAsync(ExecMsgSubscribe<dyn SubscriberAsync>),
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
    fn unsubscribe(&self, msg_type: TypeId,sender: Sender) {
        let mut guard = self.senders.write().unwrap();
        let del = if let Some(s) = guard.get_mut(&msg_type) {
            s.retain(|item| *item != sender);
            s.len() == 0
        } else { false };
        if del {
            guard.remove(&msg_type);
        }
    }
    
    fn remove_sender(&self, sender: Sender) {
        let mut guard = self.senders.write().unwrap();
        for (_msg_type, senders) in guard.iter_mut() {
            senders.retain(|item| *item != sender)
        }
        guard.retain(|_key, value|value.len() > 0);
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

pub struct ExecutorProxy<S : ?Sized + 'static> {
    sender: Sender,
    router: Weak<Router>,
    mythread: ThreadId,
    _type: std::marker::PhantomData<S>
}

pub type SyncExecutorProxy = ExecutorProxy<dyn Subscriber>;
pub type AsyncExecutorProxy = ExecutorProxy<dyn SubscriberAsync>;

impl <S: ?Sized + 'static> ExecutorProxy<S> {
    fn new(sender: Sender, router: Weak<Router>) -> Self {
        Self {
            sender,
            router,
            mythread: std::thread::current().id(),
            _type: std::marker::PhantomData,
        }
    }
    pub fn stop(&self) {
        self.sender
            .send_control(ControlMsg::Stop)
            .unwrap_or_else(|_| error!("Error sending Stop"));
    }
}

impl <S: ?Sized + 'static> Clone for ExecutorProxy<S> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            router: self.router.clone(),
            mythread: self.mythread.clone(),
            _type: std::marker::PhantomData
        }
    }
}

impl ExecutorProxy<dyn Subscriber> {
    pub fn subscribe(
        &self,
        subscriber: Box<dyn Subscriber>,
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
            .send_control(self.make_control_message(subscriber, handle, msg_types))
            .unwrap_or_else(|_| error!("Error sending AddSubscriber"));
        handle
    }
    fn make_control_message(&self,
         sub: Box<dyn Subscriber>, handle : Handle,msg_types: Vec<TypeId>) -> ControlMsg {
        ControlMsg::Subscribe( ExecMsgSubscribe::<dyn Subscriber> {
                sub,
                handle,
                msg_types,
        })
    }
}

impl ExecutorProxy<dyn SubscriberAsync> {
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
            .send_control(self.make_control_message(subscriber, handle, msg_types))
            .unwrap_or_else(|_| error!("Error sending AddSubscriber"));
        handle
    }
    fn make_control_message(&self,
        sub: Box<dyn SubscriberAsync>, handle: Handle,msg_types: Vec<TypeId>) -> ControlMsg {
        ControlMsg::SubscribeAsync(ExecMsgSubscribe::<dyn SubscriberAsync> {
                sub,
                handle,
                msg_types,
        })
    }
}

struct ExecutorBase <S : ?Sized> {
    subscribers: BTreeMap<Handle, Box<S>>,
    msg_map: BTreeMap<TypeId, Vec<Handle>>,
}

impl <S : ?Sized> ExecutorBase<S> {
    fn new() -> Self {
        Self {
            subscribers: BTreeMap::new(),
            msg_map: BTreeMap::new(),
        }
    }

    fn add_subscriber(&mut self, handle: Handle, subscriber: Box<S>) {
        if let std::collections::btree_map::Entry::Vacant(e) = self.subscribers.entry(handle) {
            e.insert(subscriber);
        } else {
            error!("The Handle already exists")
        }
    }

    fn subscribe(&mut self, msg: ExecMsgSubscribe<S>) {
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
}

impl ExecutorBase<dyn Subscriber> {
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

impl ExecutorBase<dyn SubscriberAsync> {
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

pub struct SimpleExecutor {
    base: ExecutorBase<dyn Subscriber>,
    router: Weak<Router>,
    sender: Arc<StdMsgSender<Message>>,
    receiver: StdMsgReceiver<Message>,
    running: bool,
}

impl SimpleExecutor {
    pub fn new(router: &Arc<Router>) -> Self {
        let (sender, receiver) = std::sync::mpsc::channel::<Message>();
        SimpleExecutor {
            base: ExecutorBase::<dyn Subscriber>::new(),
            router: Arc::downgrade(router),
            sender: Arc::new(sender),
            receiver,
            running: false,
        }
    }

    pub fn get_proxy(&self) -> ExecutorProxy<dyn Subscriber> {
        ExecutorProxy::<dyn Subscriber>::new(Sender::from_std(&self.sender), self.router.clone())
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

pub struct TokioExecutor {
    base: ExecutorBase<dyn SubscriberAsync>,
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
            base: ExecutorBase::<dyn SubscriberAsync>::new(),
            router: Arc::downgrade(router),
            sender,
            receiver,
            runtime: Some(runtime),
            handle,
            running: false,
        }
    }

    pub fn get_proxy(&self) -> ExecutorProxy<dyn SubscriberAsync> {
        ExecutorProxy::<dyn SubscriberAsync>::new(Sender::from_tokio(&self.sender), self.router.clone())
    }

    pub fn get_runtime_handle(&self) -> &tokio::runtime::Handle {
        &self.handle
    }

    pub fn run(mut self, startup: impl AsyncFn()) {
        info!("Tokio Executor has started");
        let local = tokio::task::LocalSet::new();
        self.running = true;
        let rt = self.runtime.take().unwrap();
        rt.block_on(async {
            startup().await;
            local.run_until(async move {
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
