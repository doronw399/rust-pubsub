use async_trait::async_trait;
use log::{debug, error, info};
use std::any::{Any, TypeId};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Receiver as StdMsgReceiver;
use std::sync::mpsc::Sender as StdMsgSender;
use std::sync::mpsc::TryRecvError as StdTryRecvError;
use std::sync::{Arc, RwLock, Weak};
use std::thread::ThreadId;
use tokio::sync::mpsc::Receiver as TokioReceiver;
use tokio::sync::mpsc::Sender as TokioSender;
use tokio::sync::mpsc::WeakSender as TokioWeakSender;
use tokio::sync::mpsc::error::TryRecvError as TokioTryRecvError;

pub type Error = Box<dyn std::error::Error>;

type StdWeakSender<T> = Weak<StdMsgSender<T>>;

pub trait Subscriber: Send {
    fn notify(&mut self, msg: DataMsg);
    fn set_handle(&mut self, _handle : Handle) {}
}

#[async_trait(?Send)]
pub trait SubscriberAsync: Send {
    async fn notify(&mut self, msg: DataMsg);
    fn set_handle(&mut self, _handle : Handle) {}
}

struct ExecMsgSubscribe<S: ?Sized> {
    handle: Handle,
    sub: Box<S>,
    msg_types: Vec<TypeId>,
}

struct ExecMsgUnsubscribe {
    handle: Handle,
}

pub type DataMsg = Arc<dyn Any + Send + Sync>;
enum ControlMsg {
    Stop,
    Subscribe(ExecMsgSubscribe<dyn Subscriber>),
    SubscribeAsync(ExecMsgSubscribe<dyn SubscriberAsync>),
    Unsubscribe(ExecMsgUnsubscribe),
}

enum Sender<M: 'static> {
    Std(StdWeakSender<M>),
    Tokio(TokioWeakSender<M>),
}

impl <M: 'static> Sender<M> {
    fn from_std(sender: &Arc<StdMsgSender<M>>) -> Self {
        Sender::Std(Arc::downgrade(sender))
    }
    fn from_tokio(sender: &TokioSender<M>) -> Self {
        Sender::Tokio(sender.downgrade())
    }

    fn send_msg(&self, msg: M) -> Result<(), Error> {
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
                    inner.blocking_send(msg).map_err(|e| Box::new(e) as Error)
                } else {
                    debug!("Tokio ExecutorBase deleted");
                    Result::Ok(())
                }
            }
        }
    }
    async fn send_msg_async(&self, msg: M) -> Result<(), Error> {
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
                    inner.send(msg).await.map_err(|e| Box::new(e) as Error)
                } else {
                    debug!("Tokio ExecutorBase deleted");
                    Result::Ok(())
                }
            }
        }
    }
}

impl <M: 'static> Clone for Sender<M> {
    fn clone(&self) -> Self {
        match self {
            Sender::Std(s) => Sender::Std(s.clone()),
            Sender::Tokio(s) => Sender::Tokio(s.clone()),
        }
    }
}

impl <M> PartialEq for Sender<M> {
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
    senders: RwLock<BTreeMap<TypeId, Vec<Sender<DataMsg>>>>,
}

impl Router {
    pub fn new() -> Arc<Self> {
        let s = Self {
            senders: RwLock::new(BTreeMap::new()),
        };
        Arc::new(s)
    }

    fn subscribe(&self, msg_type: TypeId, sender: Sender<DataMsg>) {
        let mut guard = self.senders.write().unwrap();
        let s = guard.entry(msg_type).or_default();
        if !s.contains(&sender) {
            s.push(sender);
        }
    }
    fn unsubscribe(&self, msg_type: &TypeId, sender: &Sender<DataMsg>) {
        let mut guard = self.senders.write().unwrap();
        let del = if let Some(s) = guard.get_mut(msg_type) {
            s.retain(|item| item != sender);
            s.is_empty()
        } else {
            false
        };
        if del {
            guard.remove(msg_type);
        }
    }

    fn remove_sender(&self, sender: &Sender<DataMsg>) {
        let mut guard = self.senders.write().unwrap();
        for (_msg_type, senders) in guard.iter_mut() {
            senders.retain(|item| item != sender)
        }
        guard.retain(|_key, value| !value.is_empty());
    }

    pub fn publish_msg(&self, msg: DataMsg) {
        let msg_type = (*msg).type_id();
        let mut senders = Vec::<Sender<DataMsg>>::new();
        {
            let guard = self.senders.read().unwrap();
            if let Some(s) = guard.get(&msg_type) {
                senders = s.clone();
            }
        }
        for s in senders {
            s.send_msg(msg.clone())
                .unwrap_or_else(|e| error!("Error sending data {}", e))
        }
    }
    pub fn publish<M: 'static + Send + Sync>(&self, msg: M) {
        self.publish_msg(Arc::new(msg));
    }
    pub async fn publish_async<M: 'static + Send + Sync>(&self, msg: M) {
        self.publish_msg_async(Arc::new(msg)).await
    }
    pub async fn publish_msg_async(&self, msg: DataMsg) {
        let msg_type = (*msg).type_id();
        let mut senders = Vec::<Sender<DataMsg>>::new();
        {
            let guard = self.senders.read().unwrap();
            if let Some(s) = guard.get(&msg_type) {
                senders = s.clone();
            }
        }
        for s in senders {
            s.send_msg_async(msg.clone())
                .await
                .unwrap_or_else(|e| error!("Error sending data {}", e))
        }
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

pub struct ExecutorProxy<S: ?Sized + 'static> {
    data_sender: Sender<DataMsg>,
    control_sender: Sender<ControlMsg>,
    router: Weak<Router>,
    mythread: ThreadId,
    _type: std::marker::PhantomData<S>,
}

pub type SyncExecutorProxy = ExecutorProxy<dyn Subscriber>;
pub type AsyncExecutorProxy = ExecutorProxy<dyn SubscriberAsync>;

impl<S: ?Sized + 'static> ExecutorProxy<S> {
    fn new(data_sender: Sender<DataMsg>,
            control_sender: Sender<ControlMsg>,
            router: Weak<Router>) -> Self {
        Self {
            data_sender,
            control_sender,
            router,
            mythread: std::thread::current().id(),
            _type: std::marker::PhantomData,
        }
    }
}

impl<S: ?Sized + 'static> Clone for ExecutorProxy<S> {
    fn clone(&self) -> Self {
        Self {
            data_sender: self.data_sender.clone(),
            control_sender: self.control_sender.clone(),
            router: self.router.clone(),
            mythread: self.mythread,
            _type: std::marker::PhantomData,
        }
    }
}

impl ExecutorProxy<dyn Subscriber> {
    pub fn subscribe(&self, 
            mut subscriber: Box<dyn Subscriber>, msg_types: Vec<TypeId>) -> Handle {
        let handle = Handle::new();
        subscriber.set_handle(handle);
        if let Some(r) = self.router.upgrade() {
            for t in msg_types.iter() {
                r.subscribe(*t, self.data_sender.clone());
            }
        }
        let msg = ControlMsg::Subscribe(ExecMsgSubscribe::<dyn Subscriber> {
            sub: subscriber,
            handle,
            msg_types,
        });
        self.control_sender
            .send_msg(msg)
            .unwrap_or_else(|_| error!("Error sending AddSubscriber"));
        handle
    }
    pub fn stop(&self) {
        self.control_sender
            .send_msg(ControlMsg::Stop)
            .unwrap_or_else(|_| error!("Error sending Stop"));
    }
    pub fn unsubscribe(&self, handle: Handle) {
        let msg = ControlMsg::Unsubscribe(ExecMsgUnsubscribe { handle });
        self.control_sender
            .send_msg(msg)
            .unwrap_or_else(|_| error!("Error sending AddSubscriber"));
    }
}

impl ExecutorProxy<dyn SubscriberAsync> {
    pub async fn subscribe(
        &self,
        mut subscriber: Box<dyn SubscriberAsync>,
        msg_types: Vec<TypeId>,
    ) -> Handle {
        let handle = Handle::new();
        subscriber.set_handle(handle);
        if let Some(r) = self.router.upgrade() {
            for t in msg_types.iter() {
                r.subscribe(*t, self.data_sender.clone());
            }
        }
        let msg = ControlMsg::SubscribeAsync(ExecMsgSubscribe::<dyn SubscriberAsync> {
            sub: subscriber,
            handle,
            msg_types,
        });
        self.control_sender
            .send_msg_async(msg)
            .await
            .unwrap_or_else(|_| error!("Error sending AddSubscriber"));
        handle
    }
    pub async fn stop(&self) {
        self.control_sender
            .send_msg_async(ControlMsg::Stop)
            .await
            .unwrap_or_else(|_| error!("Error sending Stop"));
    }
    pub async fn unsubscribe(&self, handle: Handle) {
        assert!(self.mythread == std::thread::current().id());
        let msg = ControlMsg::Unsubscribe(ExecMsgUnsubscribe { handle });
        self.control_sender
            .send_msg_async(msg)
            .await
            .unwrap_or_else(|_| error!("Error sending AddSubscriber"));
    }
}

struct ExecutorBase<S: ?Sized> {
    subscribers: BTreeMap<Handle, Box<S>>,
    msg_map: BTreeMap<TypeId, Vec<Handle>>,
    router: Weak<Router>,
    data_sender: Sender<DataMsg>,
    control_sender: Sender<ControlMsg>,
}

impl<S: ?Sized> ExecutorBase<S> {
    fn new(router: &Arc<Router>, 
            data_sender: Sender<DataMsg>, control_sender: Sender<ControlMsg>) -> Self {
        Self {
            subscribers: BTreeMap::new(),
            msg_map: BTreeMap::new(),
            router: Arc::downgrade(router),
            data_sender,
            control_sender,
        }
    }

    fn add_subscriber(&mut self, handle: Handle, subscriber: Box<S>) {
        if let std::collections::btree_map::Entry::Vacant(e) = self.subscribers.entry(handle) {
            e.insert(subscriber);
        } else {
            error!("The Handle already exists")
        }
    }

    pub fn get_proxy(&self) -> ExecutorProxy<S> {
        ExecutorProxy::<S>::new(
            self.data_sender.clone(),
            self.control_sender.clone(),
            self.router.clone()
        )
    }

    fn unsubscribe(&mut self, msg: ExecMsgUnsubscribe) {
        for (msg_type, handles) in self.msg_map.iter_mut() {
            if handles.contains(&msg.handle) {
                if let Some(r) = self.router.upgrade() {
                    r.unsubscribe(msg_type, &self.data_sender);
                }
                handles.retain(|&item| item != msg.handle);
            }
        }
        self.subscribers.remove(&msg.handle);
        self.msg_map.retain(|_key, handles| !handles.is_empty());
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

impl<S: ?Sized> Drop for ExecutorBase<S> {
    fn drop(&mut self) {
        if let Some(r) = self.router.upgrade() {
            r.remove_sender(&self.data_sender);
        }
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
    data_receiver: StdMsgReceiver<DataMsg>,
    _data_sender: Arc<StdMsgSender<DataMsg>>,
    control_receiver: StdMsgReceiver<ControlMsg>,
    _control_sender: Arc<StdMsgSender<ControlMsg>>,
    running: bool,
}

impl SimpleExecutor {
    pub fn new(router: &Arc<Router>) -> Self {
        let (data_sender, data_receiver) = std::sync::mpsc::channel::<DataMsg>();
        let (control_sender, control_receiver) = std::sync::mpsc::channel::<ControlMsg>();
        let arc_data_sender = Arc::new(data_sender);
        let arc_control_sender = Arc::new(control_sender);
        SimpleExecutor {
            base: ExecutorBase::<dyn Subscriber>::new(
                      router, 
                      Sender::from_std(&arc_data_sender),
                      Sender::from_std(&arc_control_sender)
            ),
            data_receiver,
            _data_sender: arc_data_sender,
            control_receiver,
            _control_sender: arc_control_sender,
            running: false,
        }
    }
    pub fn get_proxy(&self) -> ExecutorProxy<dyn Subscriber> {
        self.base.get_proxy()
    }

    pub fn run(&mut self) {
        info!("Simple Executor has started");
        self.running = true;
        while self.running {
            loop {
                match self.control_receiver.try_recv() {
                    Ok(m) => { self.process_internal(m); },
                    Err(e) => {
                        if e == StdTryRecvError::Disconnected {
                            error!("Control channel disconnected");
                            self.running = false;
                        }
                        break;
                    }
                }
            }
            if !self.running {
                break;
            }

            if let Ok(msg) = self.data_receiver.recv() {
                self.base.notify(msg);
            } else {
                error!("Data channel disconnected");
            }
        }
        info!("Simple Executor has stopped");
    }

    fn process_internal(&mut self, msg: ControlMsg) {
        match msg {
            ControlMsg::Stop => self.running = false,
            ControlMsg::Subscribe(m) => self.base.subscribe(m),
            ControlMsg::Unsubscribe(m) => self.base.unsubscribe(m),
            _ => {
                error!("Unexpected DataMsg");
            }
        }
    }
}

pub struct TokioExecutor {
    base: ExecutorBase<dyn SubscriberAsync>,
    runtime: Option<tokio::runtime::Runtime>,
    handle: tokio::runtime::Handle,
    data_receiver: TokioReceiver<DataMsg>,
    _data_sender: TokioSender<DataMsg>,
    control_receiver: TokioReceiver<ControlMsg>,
    _control_sender: TokioSender<ControlMsg>,
    running: bool,
}

impl TokioExecutor {
    pub fn new(router: &Arc<Router>) -> Self {
        let (data_sender, data_receiver) = tokio::sync::mpsc::channel::<DataMsg>(100);
        let (control_sender, control_receiver) = tokio::sync::mpsc::channel::<ControlMsg>(100);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        TokioExecutor {
            base: ExecutorBase::<dyn SubscriberAsync>::new(
                      router, 
                      Sender::from_tokio(&data_sender),
                      Sender::from_tokio(&control_sender),
            ),
            runtime: Some(runtime),
            handle,
            data_receiver,
            _data_sender: data_sender,
            control_receiver,
            _control_sender: control_sender,
            running: false,
        }
    }

    pub fn get_proxy(&self) -> ExecutorProxy<dyn SubscriberAsync> {
        self.base.get_proxy()
    }

    pub fn get_runtime_handle(&self) -> &tokio::runtime::Handle {
        &self.handle
    }

    async fn do_run(&mut self) {
        while self.running {
            loop {
                match self.control_receiver.try_recv() {
                    Ok(m) => {
                        self.process_internal(m);
                    }
                    Err(e) => {
                        if e == TokioTryRecvError::Disconnected {
                            error!("Control channel disconnected");
                            self.running = false;
                        }
                        break;
                    }
                }
            }
            if !self.running {
                break;
            }
            if let Some(msg) = self.data_receiver.recv().await {
                self.base.notify(msg).await;
            } else {
                error!("Data channel disconnected");
            }
        }
    }

    pub fn run(mut self, startup: impl AsyncFn()) {
        info!("Tokio Executor has started");

        self.running = true;
        let local = tokio::task::LocalSet::new();
        let rt = self.runtime.take().unwrap();
        rt.block_on(async move {
            startup().await;
            local.run_until(async move {
                self.do_run().await;
            }).await;
        });
        info!("Tokio Executor has stopped");
    }

    fn process_internal(&mut self, msg: ControlMsg) {
        match msg {
            ControlMsg::Stop => self.running = false,
            ControlMsg::SubscribeAsync(m) => self.base.subscribe(m),
            ControlMsg::Unsubscribe(m) => self.base.unsubscribe(m),
            _ => {
                error!("unexpected DataMsg");
            }
        }
    }
}
