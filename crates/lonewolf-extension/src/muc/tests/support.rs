// SPDX-License-Identifier: Apache-2.0

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use futures_executor::block_on;
use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{Element, RoutedStanza, Stanza, StanzaNamespace, StanzaType};
use tempfile::TempDir;

use crate::delivery::{DeliveryError, DeliveryFuture, HandlerError, HostLookup};
use crate::muc::Muc;
use crate::muc::room::{QueueBudgets, Registry, Sourced};
use crate::service::tests::RecordingFanOut;
use crate::service::{
    FanOut, LaneId, Outgoing, ServiceContext, ServiceHandler, ServiceOutbound, StanzaSource,
    UndeliverableReport,
};
use crate::{HostOptions, OptionsError};

pub(crate) type G = GlobalChunkAllocator;
type Task = Pin<Box<dyn Future<Output = ()>>>;

pub(crate) const SERVICE: &str = "conference.localhost";

/// One stanza as a lane would deliver it.
#[derive(Clone, Debug)]
pub(crate) struct Out {
    pub(crate) weight: Option<u32>,
    pub(crate) declared: bool,
    pub(crate) best_effort: bool,
    pub(crate) recipient: u64,
    pub(crate) to: String,
    pub(crate) from: String,
    pub(crate) xml: String,
}

pub(crate) fn describe(stanza: &RoutedStanza<G>) -> (String, String, String) {
    let view = stanza.resolve().unwrap();
    let mut xml = String::new();
    view.write_xml(&mut xml).unwrap();
    let address = |jid: Option<lonewolf_xmpp::jid::JidRef<'_>>| {
        jid.map(|jid| jid.as_str().to_owned()).unwrap_or_default()
    };
    (
        address(view.to().unwrap()),
        address(view.from().unwrap()),
        xml,
    )
}

/// Runs every source to its end, in order, and requires each stanza to build.
pub(crate) fn drain(sources: Vec<Sourced<G>>) -> Vec<Out> {
    let mut out = Vec::new();
    for Sourced {
        weight, mut source, ..
    } in sources
    {
        let declared = source.single_recipient();
        let best_effort = source.best_effort();
        while let Some(item) = source.next() {
            let Outgoing { stanza, recipient } = item.unwrap();
            let (to, from, xml) = describe(&stanza);
            out.push(Out {
                weight,
                declared,
                best_effort,
                recipient,
                to,
                from,
                xml,
            });
        }
    }
    out
}

pub(crate) struct El {
    name: &'static str,
    namespace: &'static str,
    attributes: Vec<(&'static str, String)>,
    namespaced: Vec<(&'static str, String, String)>,
    text: Option<String>,
    children: Vec<El>,
}

pub(crate) fn el(name: &'static str, namespace: &'static str) -> El {
    El {
        name,
        namespace,
        attributes: Vec::new(),
        namespaced: Vec::new(),
        text: None,
        children: Vec::new(),
    }
}

impl El {
    pub(crate) fn attr(mut self, name: &'static str, value: &str) -> Self {
        self.attributes.push((name, value.to_owned()));
        self
    }

    pub(crate) fn attr_in(mut self, name: &'static str, namespace: &str, value: &str) -> Self {
        self.namespaced
            .push((name, namespace.to_owned(), value.to_owned()));
        self
    }

    pub(crate) fn text(mut self, text: &str) -> Self {
        self.text = Some(text.to_owned());
        self
    }

    pub(crate) fn child(mut self, child: El) -> Self {
        self.children.push(child);
        self
    }

    fn build(&self, arena: &mut Arena<G>) -> Element {
        let children = self
            .children
            .iter()
            .map(|child| child.build(arena))
            .collect::<Vec<_>>();
        let mut builder = Element::builder_in(self.name, self.namespace, arena).unwrap();
        for (name, value) in &self.attributes {
            builder = builder.attribute(name, "", value).unwrap();
        }
        for (name, namespace, value) in &self.namespaced {
            builder = builder.attribute(name, namespace, value).unwrap();
        }
        if let Some(text) = &self.text {
            builder = builder.text(text).unwrap();
        }
        for child in children {
            builder = builder.child(child).unwrap();
        }
        builder.build().unwrap()
    }
}

/// Puts `declarations + 1` namespace declarations in scope: one per attribute and the element's own.
pub(crate) fn crowded(declarations: usize) -> El {
    (0..declarations).fold(el("crowd", "urn:lonewolf:test:crowd"), |element, index| {
        element.attr_in("a", &format!("urn:lonewolf:test:{index}"), "v")
    })
}

pub(crate) fn stanza(
    stanza_type: StanzaType,
    from: &str,
    to: &str,
    id: Option<&str>,
    children: &[El],
) -> RoutedStanza<G> {
    stanza_in(stanza_type, from, to, id, None, children)
}

pub(crate) fn stanza_in(
    stanza_type: StanzaType,
    from: &str,
    to: &str,
    id: Option<&str>,
    lang: Option<&str>,
    children: &[El],
) -> RoutedStanza<G> {
    stanza_scoped(
        stanza_type,
        StanzaNamespace::Client,
        from,
        to,
        id,
        lang,
        children,
    )
}

pub(crate) fn stanza_scoped(
    stanza_type: StanzaType,
    namespace: StanzaNamespace,
    from: &str,
    to: &str,
    id: Option<&str>,
    lang: Option<&str>,
    children: &[El],
) -> RoutedStanza<G> {
    let mut arena: Arena<G> = Arena::try_new(ArenaConfig {
        max_reserved_bytes: (64 << 20).try_into().unwrap(),
        ..ArenaConfig::default()
    })
    .unwrap();
    let from = Jid::parse_in(from, &mut arena).unwrap();
    let to = Jid::parse_in(to, &mut arena).unwrap();
    let children = children
        .iter()
        .map(|child| child.build(&mut arena))
        .collect::<Vec<_>>();
    let mut builder = Stanza::builder_in(stanza_type, namespace, &mut arena)
        .id(id)
        .unwrap()
        .lang(lang)
        .unwrap()
        .from(Some(from))
        .unwrap()
        .to(Some(to))
        .unwrap();
    for child in children {
        builder = builder.child(child).unwrap();
    }
    let stanza = builder.build().unwrap();
    RoutedStanza::from_parts(stanza, arena)
}

pub(crate) struct TestOutbound {
    pub(crate) fan_out: Arc<RecordingFanOut>,
    tasks: RefCell<Vec<Task>>,
    pub(crate) routed: RefCell<Vec<RoutedStanza<G>>>,
    pub(crate) detaching: RefCell<bool>,
}

impl HostLookup for TestOutbound {
    fn is_local_host(&self, domain: &str) -> bool {
        domain == "localhost"
    }

    fn is_component_domain(&self, domain: &str) -> bool {
        domain == "component.localhost"
    }
}

impl ServiceOutbound<G> for TestOutbound {
    fn arena(&self) -> Result<Arena<G>, DeliveryError> {
        Ok(Arena::try_new(ArenaConfig::default())?)
    }

    fn route<'a>(&'a self, stanza: RoutedStanza<G>) -> DeliveryFuture<'a> {
        self.routed.borrow_mut().push(stanza);
        Box::pin(async { Ok(()) })
    }

    fn fan_out(&self) -> Option<Arc<dyn FanOut<G>>> {
        Some(Arc::clone(&self.fan_out) as Arc<dyn FanOut<G>>)
    }

    fn detach(&self, task: Task) -> Result<(), Task> {
        if !*self.detaching.borrow() {
            return Err(task);
        }
        self.tasks.borrow_mut().push(task);
        Ok(())
    }
}

pub(crate) struct Harness {
    pub(crate) muc: Muc<G>,
    pub(crate) outbound: TestOutbound,
    storage: RedbStorage,
    _directory: TempDir,
}

impl Harness {
    pub(crate) fn new(lanes: usize, budget: u32, options: Option<&str>) -> Self {
        Self::with_budgets(lanes, budget, options, QueueBudgets::PRODUCTION)
    }

    pub(crate) fn with_budgets(
        lanes: usize,
        budget: u32,
        options: Option<&str>,
        budgets: QueueBudgets,
    ) -> Self {
        let table = options.map(|options| toml::from_str::<toml::Table>(options).unwrap());
        let muc = Muc::<G>::from_hosts_with_budgets(
            &[HostOptions {
                domain: "localhost",
                options: table.as_ref(),
            }],
            budgets,
        )
        .map_err(|error: OptionsError| error.reason)
        .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat")).unwrap();
        Self {
            muc,
            outbound: TestOutbound {
                fan_out: Arc::new(RecordingFanOut::new(lanes, budget)),
                tasks: RefCell::new(Vec::new()),
                routed: RefCell::new(Vec::new()),
                detaching: RefCell::new(true),
            },
            storage,
            _directory: directory,
        }
    }

    fn context(&self) -> ServiceContext<'_, G, RedbStorage> {
        ServiceContext {
            domain: SERVICE,
            storage: &self.storage,
            outbound: &self.outbound,
        }
    }

    pub(crate) fn send(&self, lane: u16, stanza: RoutedStanza<G>) -> Result<(), HandlerError> {
        self.outbound.fan_out.set_current(LaneId::new(lane));
        block_on(<Muc<G> as ServiceHandler<G, RedbStorage>>::route(
            &self.muc,
            stanza,
            self.context(),
        ))
    }

    pub(crate) fn report(&self, lane: u16, report: UndeliverableReport<'_>) {
        self.outbound.fan_out.set_current(LaneId::new(lane));
        block_on(<Muc<G> as ServiceHandler<G, RedbStorage>>::undeliverable(
            &self.muc,
            self.context(),
            report,
        ));
    }

    /// Polls the handler's report future once, so a test can tell whether it waits.
    pub(crate) fn try_report(&self, lane: u16, report: UndeliverableReport<'_>) -> Poll<()> {
        self.outbound.fan_out.set_current(LaneId::new(lane));
        let mut context = Context::from_waker(Waker::noop());
        let mut future = <Muc<G> as ServiceHandler<G, RedbStorage>>::undeliverable(
            &self.muc,
            self.context(),
            report,
        );
        future.as_mut().poll(&mut context)
    }

    /// Lets every room actor handle the commands queued so far.
    pub(crate) fn poll(&self) {
        let mut context = Context::from_waker(Waker::noop());
        for _ in 0..16 {
            self.outbound
                .tasks
                .borrow_mut()
                .retain_mut(|task| task.as_mut().poll(&mut context).is_pending());
        }
    }

    pub(crate) fn queued_bytes(&self, room: &str) -> Option<usize> {
        self.registry().queued_bytes(room)
    }

    pub(crate) fn service_queued_bytes(&self) -> usize {
        self.registry().service_queued_bytes()
    }

    pub(crate) fn visits_held(&self, account: &str, domain: &str) -> (usize, usize) {
        self.registry().visits_held(account, domain)
    }

    fn registry(&self) -> &Registry<G> {
        self.muc.service(SERVICE).unwrap().1
    }

    pub(crate) fn live_rooms(&self) -> usize {
        self.outbound.tasks.borrow().len()
    }

    /// Polls the actors, then delivers what each lane queued, lane by lane.
    pub(crate) fn delivered(&self) -> Vec<Out> {
        self.poll();
        let mut out = Vec::new();
        for lane in 0..self.outbound.fan_out.lanes() {
            let lane = LaneId::new(u16::try_from(lane).unwrap());
            for submission in self.outbound.fan_out.take_submissions(lane) {
                let declared = submission.source.single_recipient();
                let best_effort = submission.source.best_effort();
                let weight = submission.weight;
                let mut source = submission.source;
                while let Some(item) = StanzaSource::next(&mut *source) {
                    let Outgoing { stanza, recipient } = item.unwrap();
                    let (to, from, xml) = describe(&stanza);
                    out.push(Out {
                        weight,
                        declared,
                        best_effort,
                        recipient,
                        to,
                        from,
                        xml,
                    });
                }
            }
        }
        out
    }

    pub(crate) fn routed(&self) -> Vec<String> {
        self.outbound
            .routed
            .borrow_mut()
            .drain(..)
            .map(|stanza| describe(&stanza).2)
            .collect()
    }
}
