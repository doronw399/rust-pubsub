//Copyright Doron Wloschowsky 2026

//!A Publish and Subscribe Framework for Rust Applications
//!
//!This framework is designed to form the basis of Agents or other
//!UI Applications where there are a number of different internal
//!Modules that need to communicate with one another
//!
//!This Framework allows each module to subscribe to a number of messages
//!and in turn may publish a number of messages. These messages form the sum
//!total of all cross module communication. It is all asynchronous and all 
//!thread safe without any complicated use of locks
//!
//!It also eliminates the need for complicated plumbing between modules
//!since a publisher does not need to know how to reach the recipient of
//!its messages. The framework takes care of it all.
//!
//!There are 3 Basic components:
//!1. The Router - this is shared between all threads and modules. It is 
//!   where messages are publishes
//!2. The Executors - this is a per thread executor that implements a run 
//!   loop for the thread. This crate supplies two flavours:
//!   The SimpleExecutor and The TokioExecutor.
//!3. Subscribers - this is implemented by the user. It receive the messages
//!   to which is it subscribed
//!
//!The router is common across all thread, an executor is per thread since it
//!pauses the current thread to process messages.
//!Many subscribers may live in a single executor
//!
//!Subscribers will subscribe to a particular type (TypeId) and the router
//!will send all published messages of the same type to it.

use async_trait::async_trait;
use log::{debug, error, info};
use std::any::{Any, TypeId};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Receiver as StdMsgReceiver;
use std::sync::mpsc::SyncSender as StdMsgSender;
use std::sync::mpsc::TryRecvError as StdTryRecvError;
use std::sync::{Arc, RwLock, Weak};
use tokio::sync::mpsc::Receiver as TokioReceiver;
use tokio::sync::mpsc::Sender as TokioSender;
use tokio::sync::mpsc::WeakSender as TokioWeakSender;

pub type Error = Box<dyn std::error::Error>;

type StdWeakSender<T> = Weak<StdMsgSender<T>>;

const CHANNEL_SIZE : usize = 100;

///This is the trait that the user needs to receive
///for their synchronous module. It will need to subscribe
///to all messages that it needs to process
pub trait Subscriber: Send {
    ///This gets called when a subscribed message comes in
    ///The user implementation will then process these messages
    fn notify(&mut self, msg: DataMsg);
    ///Sets the subscribers handle. The subscriber can then use
    ///this handle to unsubscribe later on
    fn set_handle(&mut self, _handle: Handle) {}
}

///This is the trait that the user needs to receive
///for their asynchronous module. It will need to subscribe
///to all messages that it needs to process
#[async_trait(?Send)]
pub trait SubscriberAsync: Send {
    ///This gets called when a subscribed message comes in
    ///The user implementation will then process these messages
    async fn notify(&mut self, msg: DataMsg);
    ///Sets the subscribers handle. The subscriber can then use
    ///this handle to unsubscribe later on
    fn set_handle(&mut self, _handle: Handle) {}
}

struct ExecMsgSubscribe<S: ?Sized> {
    handle: Handle,
    sub: Box<S>,
    msg_types: Vec<TypeId>,
}

struct ExecMsgUnsubscribe {
    handle: Handle,
}
/// Provides the basis for all normal messages
/// The message can be shared across threads and is expected
/// to be read-only (and therefore Sync)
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

impl<M: 'static> Sender<M> {
    fn from_std(sender: &Arc<StdMsgSender<M>>) -> Self {
        Sender::Std(Arc::downgrade(sender))
    }
    fn from_tokio(sender: &TokioSender<M>) -> Self {
        Sender::Tokio(sender.downgrade())
    }

    fn send_msg(&self, msg: M) -> Result<(), Error> {
        if tokio::runtime::Handle::try_current().is_ok() {
            panic!("send_msg must be called from an async context");
        }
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

impl<M: 'static> Clone for Sender<M> {
    fn clone(&self) -> Self {
        match self {
            Sender::Std(s) => Sender::Std(s.clone()),
            Sender::Tokio(s) => Sender::Tokio(s.clone()),
        }
    }
}

impl<M> PartialEq for Sender<M> {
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

///Responsible for routing all application messages
pub struct Router {
    senders: RwLock<BTreeMap<TypeId, Arc<Vec<Sender<DataMsg>>>>>,
    //the Arc is used only for publishing to ensure we don't copy
    //the data unnecessarily
}

impl Router {
    ///Creates a new router. Normally only one router is needed per application
    ///Unless a user decides to partition messages into multiple domains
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
            debug_assert_eq!(Arc::strong_count(s), 1);
            Arc::make_mut(s).push(sender);
        }
    }
    fn unsubscribe(&self, msg_type: &TypeId, sender: &Sender<DataMsg>) {
        let mut guard = self.senders.write().unwrap();
        let del = if let Some(s) = guard.get_mut(msg_type) {
            debug_assert_eq!(Arc::strong_count(s), 1);
            Arc::make_mut(s).retain(|item| item != sender);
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
            debug_assert_eq!(Arc::strong_count(senders), 1);
            Arc::make_mut(senders).retain(|item| item != sender)
        }
        guard.retain(|_key, value| !value.is_empty());
    }

    ///Publishes a message to be sent to all subscribers
    ///Messages are differentiated by type
    ///Can only be used outside an async context
    pub fn publish_msg(&self, msg: DataMsg) {
        let msg_type = (*msg).type_id();
        let mut senders = Arc::new(Vec::<Sender<DataMsg>>::new());
        {
            let guard = self.senders.read().unwrap();
            if let Some(s) = guard.get(&msg_type) {
                senders = s.clone();
            }
        }
        for s in senders.iter() {
            s.send_msg(msg.clone())
                .unwrap_or_else(|e| error!("Error sending data {}", e))
        }
    }
    ///Publishes a message to be sent to all subscribers
    ///Wraps the message in an Arc for dispatch
    ///Messages are differentiated by type
    ///Can only be used outside an async context
    pub fn publish<M: 'static + Send + Sync>(&self, msg: M) {
        self.publish_msg(Arc::new(msg));
    }
    ///Publishes a message to be sent to all subscribers
    ///Messages are differentiated by type
    ///Can only be used in an async context
    pub async fn publish_async<M: 'static + Send + Sync>(&self, msg: M) {
        self.publish_msg_async(Arc::new(msg)).await
    }
    ///Publishes a message to be sent to all subscribers
    ///Wraps the message in an Arc for dispatch
    ///Messages are differentiated by type
    ///Can only be used in an async context
    pub async fn publish_msg_async(&self, msg: DataMsg) {
        let msg_type = (*msg).type_id();
        let mut senders = Arc::new(Vec::<Sender<DataMsg>>::new());
        {
            let guard = self.senders.read().unwrap();
            if let Some(s) = guard.get(&msg_type) {
                senders = s.clone();
            }
        }
        for s in senders.iter() {
            s.send_msg_async(msg.clone())
                .await
                .unwrap_or_else(|e| error!("Error sending data {}", e))
        }
    }
}

///This is the handle that represents a particular subscriber 
///once it has subscribed
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Handle(u64);

impl Handle {
    fn new() -> Handle {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        Self(COUNTER.fetch_add(1, Ordering::Relaxed))
    }
}

///Since executors may be inaccessible because of the borrow check
///the user will interact with this object instead to do what needs
///doing
///This object it fetched from the real executor
///It is to be used from the same thread as the executor itself
///and may be used in subscriber implementations
pub struct ExecutorProxy<S: ?Sized + 'static> {
    data_sender: Sender<DataMsg>,
    control_sender: Sender<ControlMsg>,
    router: Weak<Router>,
    _type: std::marker::PhantomData<S>,
}

///A type alias to the executor proxy from all synchronous subscribers
pub type SyncExecutorProxy = ExecutorProxy<dyn Subscriber>;
///A type alias to the executor proxy from all asynchronous subscribers
pub type AsyncExecutorProxy = ExecutorProxy<dyn SubscriberAsync>;

impl<S: ?Sized + 'static> ExecutorProxy<S> {
    fn new(
        data_sender: Sender<DataMsg>,
        control_sender: Sender<ControlMsg>,
        router: Weak<Router>,
    ) -> Self {
        Self {
            data_sender,
            control_sender,
            router,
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
            _type: std::marker::PhantomData,
        }
    }
}

impl ExecutorProxy<dyn Subscriber> {
    ///Attaches a subscriber to an executor and registers it to a number of TypeIds
    ///The handle returned can be used to unsubscribe later
    pub fn subscribe(&self, mut subscriber: Box<dyn Subscriber>, msg_types: Vec<TypeId>) -> Handle {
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
    ///Stops the executor and abandons queued messages
    pub fn stop(&self) {
        self.control_sender
            .send_msg(ControlMsg::Stop)
            .unwrap_or_else(|_| error!("Error sending Stop"));
    }
    ///Unsubscribes a subscriber from the executor
    pub fn unsubscribe(&self, handle: Handle) {
        let msg = ControlMsg::Unsubscribe(ExecMsgUnsubscribe { handle });
        self.control_sender
            .send_msg(msg)
            .unwrap_or_else(|_| error!("Error sending AddSubscriber"));
    }
}

impl ExecutorProxy<dyn SubscriberAsync> {
    ///Attaches a subscriber to an executor and registers it to a number of TypeIds
    ///The handle returned can be used to unsubscribe later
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
    ///Stops the executor and abandons queued messages
    pub async fn stop(&self) {
        self.control_sender
            .send_msg_async(ControlMsg::Stop)
            .await
            .unwrap_or_else(|_| error!("Error sending Stop"));
    }
    ///Unsubscribes a subscriber from the executor
    pub async fn unsubscribe(&self, handle: Handle) {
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
    fn new(
        router: &Arc<Router>,
        data_sender: Sender<DataMsg>,
        control_sender: Sender<ControlMsg>,
    ) -> Self {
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
            self.router.clone(),
        )
    }

    fn unsubscribe(&mut self, msg: ExecMsgUnsubscribe) {
        for (msg_type, handles) in self.msg_map.iter_mut() {
            handles.retain(|&item| item != msg.handle);
            if handles.is_empty()
                && let Some(r) = self.router.upgrade()
            {
                r.unsubscribe(msg_type, &self.data_sender);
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

///This is a basic executor loop that receives messages dispatches
///the messages to the notify function of the subscriber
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
        let (data_sender, data_receiver) = 
                    std::sync::mpsc::sync_channel::<DataMsg>(CHANNEL_SIZE);
        let (control_sender, control_receiver) = 
                    std::sync::mpsc::sync_channel::<ControlMsg>(CHANNEL_SIZE);
        let arc_data_sender = Arc::new(data_sender);
        let arc_control_sender = Arc::new(control_sender);
        SimpleExecutor {
            base: ExecutorBase::<dyn Subscriber>::new(
                router,
                Sender::from_std(&arc_data_sender),
                Sender::from_std(&arc_control_sender),
            ),
            data_receiver,
            _data_sender: arc_data_sender,
            control_receiver,
            _control_sender: arc_control_sender,
            running: false,
        }
    }
    ///obtains a proxy since the executor itself is inaccessible
    ///in the runloop
    pub fn get_proxy(&self) -> ExecutorProxy<dyn Subscriber> {
        self.base.get_proxy()
    }

    ///Starts the runloop. The thread will then block until the executor
    ///is stopped
    pub fn run(&mut self) {
        info!("Simple Executor has started");
        self.running = true;
        while self.running {
            loop {
                match self.control_receiver.try_recv() {
                    Ok(m) => {
                        self.process_internal(m);
                    }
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

///This is a single threaded Tokio executor
///The main loop receives messages and dispatches them
///Since we are in a Tokio context, new Tokio tasks can be spawned
///to say perform socket operations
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
        let (data_sender, data_receiver) = 
                    tokio::sync::mpsc::channel::<DataMsg>(CHANNEL_SIZE);
        let (control_sender, control_receiver) = 
                    tokio::sync::mpsc::channel::<ControlMsg>(CHANNEL_SIZE);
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

    ///obtains a proxy since the executor itself is inaccessible
    ///in the runloop
    pub fn get_proxy(&self) -> ExecutorProxy<dyn SubscriberAsync> {
        self.base.get_proxy()
    }

    ///Gets the Tokio runtime handle
    ///Might be useful for entering a Tokio context or similar
    pub fn get_runtime_handle(&self) -> &tokio::runtime::Handle {
        &self.handle
    }

    async fn do_run(&mut self) {
        while self.running {
            while let Ok(m) = self.control_receiver.try_recv() {
                self.process_internal(m);
            }
            if !self.running {
                break;
            }
            tokio::select! {
                biased;
                control = self.control_receiver.recv() => {
                    if let Some(m) = control {
                        self.process_internal(m);
                    } else {
                        error!("Control channel disconnected");
                    }
                },
                data = self.data_receiver.recv() => {
                    if let Some(m) = data {
                        self.base.notify(m).await;
                    } else {
                        error!("Data channel disconnected");
                    }
                }
            }
        }
    }

    ///This blocks the main thread and launches a single 
    ///threaded instance of Tokio.
    ///`startup` may take an async closure that can be called 
    ///before entering the main runloop
    ///This may be needed for setting up subscribers or 
    ///publishing initial messages as required
    pub fn run(mut self, startup: impl AsyncFn()) {
        info!("Tokio Executor has started");

        self.running = true;
        let local = tokio::task::LocalSet::new();
        let rt = self.runtime.take().unwrap();
        rt.block_on(async move {
            startup().await;
            local
                .run_until(async move {
                    self.do_run().await;
                })
                .await;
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
