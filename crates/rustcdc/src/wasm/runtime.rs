//! WASM runtime for transform loading and execution.

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::sync::Semaphore;
use wasmparser::{ExternalKind, Parser, Payload, TypeRef, ValType};
use wasmtime::{
    Caller, Config, Engine, Instance, InstancePre, Linker, Memory, Module, Store, StoreLimits,
    StoreLimitsBuilder, Trap, TypedFunc, WasmParams, WasmResults,
};

use crate::core::{Error, Event, Result};

/// Default budget for one guest call, in milliseconds.
pub const DEFAULT_WASM_TIMEOUT_MS: u64 = 50;
/// Default linear-memory ceiling for one guest instance: 16 MiB.
pub const DEFAULT_WASM_MAX_MEMORY_BYTES: usize = 16 * 1024 * 1024;
/// Default ceiling on the serialized event handed to a guest: 1 MiB.
pub const DEFAULT_WASM_MAX_EVENT_BYTES: usize = 1024 * 1024;

/// The ABI version a module must report from `rustcdc_abi_version()`.
const ABI_VERSION: i32 = 2;
/// Tables live in host memory outside the guest's linear memory, so they need their own
/// bound. A compiled module uses one, sized by its number of indirectly called functions.
const MAX_TABLES: usize = 4;
const MAX_TABLE_ELEMENTS: usize = 100_000;

/// Point-in-time counters of a [`WasmRuntime`], from [`WasmRuntime::metrics`].
#[derive(Debug, Clone, Default)]
pub struct WasmRuntimeMetrics {
    /// Configured number of guest instances.
    pub instance_pool_size: usize,
    /// The most instances ever running at once. A pool that never exceeds one is only
    /// costing memory.
    pub instance_pool_peak_in_use: usize,
    /// Guest calls attempted.
    pub transform_total: u64,
    /// Guest calls that failed, timeouts included.
    pub transform_error_total: u64,
    /// Events the module dropped.
    pub filtered_total: u64,
    /// Guest calls interrupted for exceeding the time budget.
    pub timeout_total: u64,
}

#[derive(Debug, Default)]
struct Counters {
    peak_in_use: AtomicUsize,
    transform_total: AtomicU64,
    transform_error_total: AtomicU64,
    filtered_total: AtomicU64,
    timeout_total: AtomicU64,
}

/// Sandbox limits and module location for a WASM transform.
#[derive(Debug, Clone)]
pub struct WasmConfig {
    /// Path to the `.wasm` module.
    pub module_path: PathBuf,
    /// Budget for one guest call in milliseconds of elapsed time. Waiting for a free
    /// instance is not charged to it; time the operating system gives to another process
    /// is, so leave headroom on a host that is short of CPU.
    pub timeout_ms: u64,
    /// Linear-memory ceiling of one guest instance, in bytes. `memory.grow` past it fails
    /// inside the guest.
    pub max_memory_bytes: usize,
    /// Largest serialized event handed to the guest, in bytes. The guest holds the input,
    /// what it parses from it and its output at once, so keep this well under
    /// `max_memory_bytes`.
    pub max_event_bytes: usize,
    /// Number of guest instances, and so of events transformed at once.
    pub instance_pool_size: usize,
    /// Yield to the async executor about every `n` WASM instructions. `None` (the default)
    /// runs a guest call to its end on the calling thread; the time budget applies either
    /// way.
    pub fuel_async_yield_interval: Option<u64>,
}

impl Default for WasmConfig {
    fn default() -> Self {
        Self {
            module_path: PathBuf::new(),
            timeout_ms: DEFAULT_WASM_TIMEOUT_MS,
            max_memory_bytes: DEFAULT_WASM_MAX_MEMORY_BYTES,
            max_event_bytes: DEFAULT_WASM_MAX_EVENT_BYTES,
            instance_pool_size: 1,
            fuel_async_yield_interval: None,
        }
    }
}

/// What a WASM transform decided about an event.
#[derive(Debug, Clone)]
pub enum TransformResult {
    /// The module returned this event.
    Ok(Box<Event>),
    /// The module dropped the event: a normal outcome, not an error.
    Filtered,
}

/// A loaded transform module and its pool of sandboxed instances.
///
/// The module is compiled once. [`transform`](Self::transform) takes `&self`: concurrent
/// calls run on separate instances, up to `instance_pool_size`, and further calls wait for
/// one to come free.
pub struct WasmRuntime {
    config: WasmConfig,
    module_size_bytes: usize,
    guest: Guest,
    /// Instances not in a call. An instance is taken out for the length of a call and put
    /// back only if the call succeeded; a missing one is built when next needed.
    idle: Mutex<Vec<GuestInstance>>,
    permits: Semaphore,
    counters: Counters,
}

impl std::fmt::Debug for WasmRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WasmRuntime")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl WasmRuntime {
    /// Load the module at `path` with the default sandbox limits.
    ///
    /// # Errors
    ///
    /// As [`WasmRuntime::new_with_config`].
    pub fn new(path: impl Into<PathBuf>) -> Result<Self> {
        Self::new_with_config(WasmConfig {
            module_path: path.into(),
            ..WasmConfig::default()
        })
    }

    /// Load a module, build every instance and run each one's optional `init` export.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConfigError`] if a limit is zero or contradictory, the module
    /// imports anything outside the allowlist, lacks a required export, reports another ABI
    /// version, does not fit its limits, or fails its `init`.
    pub fn new_with_config(config: WasmConfig) -> Result<Self> {
        validate_wasm_config(&config)?;
        let module_bytes = std::fs::read(&config.module_path)?;
        validate_wasm_contract(&module_bytes)?;
        let guest = Guest::compile(&module_bytes, &config)?;
        let idle = (0..config.instance_pool_size)
            .map(|_| guest.instantiate())
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            module_size_bytes: module_bytes.len(),
            guest,
            idle: Mutex::new(idle),
            permits: Semaphore::new(config.instance_pool_size),
            counters: Counters::default(),
            config,
        })
    }

    /// Run one event through the guest.
    ///
    /// Any failure discards the instance it happened on, because a trap can leave a guest
    /// holding a lock, a half-finished allocation or a full heap. The next event meets a
    /// fresh instance, whose `init` has run again.
    ///
    /// # Errors
    ///
    /// Returns [`Error::TimeoutError`] when the guest exceeds its time budget, and
    /// [`Error::TransformError`] when the event is larger than `max_event_bytes`, the guest
    /// traps, or its output is not an event.
    pub async fn transform(&self, event: &Event) -> Result<TransformResult> {
        let event_json = serde_json::to_vec(event)?;
        if event_json.len() > self.config.max_event_bytes {
            return Err(Error::TransformError(format!(
                "event of {} bytes exceeds the WASM transform's max_event_bytes ({})",
                event_json.len(),
                self.config.max_event_bytes
            )));
        }

        let count = |counter: &AtomicU64| {
            counter.fetch_add(1, Ordering::Relaxed);
        };
        count(&self.counters.transform_total);
        match self.call(&event_json).await {
            Ok(Some(event)) => Ok(TransformResult::Ok(Box::new(event))),
            Ok(None) => {
                count(&self.counters.filtered_total);
                Ok(TransformResult::Filtered)
            }
            Err(error) => {
                if matches!(error, Error::TimeoutError(_)) {
                    count(&self.counters.timeout_total);
                }
                count(&self.counters.transform_error_total);
                Err(error)
            }
        }
    }

    async fn call(&self, event_json: &[u8]) -> Result<Option<Event>> {
        let _permit = self.permit(1).await?;
        self.counters.peak_in_use.fetch_max(
            self.config.instance_pool_size - self.permits.available_permits(),
            Ordering::Relaxed,
        );

        let idle = self.idle().pop();
        let mut instance = match idle {
            Some(instance) => instance,
            None => self.guest.instantiate().map_err(|error| {
                Error::TransformError(format!("WASM instance could not be rebuilt: {error}"))
            })?,
        };
        // Reached only on success, so an error or a cancelled future drops the instance.
        let transformed = instance.transform(event_json).await?;
        self.idle().push(instance);
        Ok(transformed)
    }

    fn idle(&self) -> std::sync::MutexGuard<'_, Vec<GuestInstance>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn permit(&self, count: u32) -> Result<tokio::sync::SemaphorePermit<'_>> {
        self.permits
            .acquire_many(count)
            .await
            .map_err(|_| Error::StateError("WASM instance pool is closed".to_string()))
    }

    /// Wait for running calls, then call the optional `shutdown` export of every instance
    /// and release them. A later [`transform`](Self::transform) builds new ones.
    ///
    /// # Errors
    ///
    /// Returns an error if a guest's `shutdown` traps or reports a non-zero status.
    pub async fn shutdown(&self) -> Result<()> {
        let all = u32::try_from(self.config.instance_pool_size).unwrap_or(u32::MAX);
        let _permits = self.permit(all).await?;
        let instances = std::mem::take(&mut *self.idle());
        for mut instance in instances {
            instance.shutdown().await?;
        }
        Ok(())
    }

    /// Sandbox limits this runtime was built with.
    pub fn config(&self) -> &WasmConfig {
        &self.config
    }

    /// Size of the loaded module in bytes.
    pub fn module_size_bytes(&self) -> usize {
        self.module_size_bytes
    }

    /// Counters since the runtime was built.
    pub fn metrics(&self) -> WasmRuntimeMetrics {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        WasmRuntimeMetrics {
            instance_pool_size: self.config.instance_pool_size,
            instance_pool_peak_in_use: self.counters.peak_in_use.load(Ordering::Relaxed),
            transform_total: read(&self.counters.transform_total),
            transform_error_total: read(&self.counters.transform_error_total),
            filtered_total: read(&self.counters.filtered_total),
            timeout_total: read(&self.counters.timeout_total),
        }
    }
}

/// The compiled module, and everything needed to build an instance of it.
struct Guest {
    engine: Engine,
    pre: InstancePre<StoreLimits>,
    limits: Limits,
    /// What `init` receives.
    init_payload: Vec<u8>,
}

#[derive(Clone, Copy)]
struct Limits {
    timeout_ms: u64,
    max_memory_bytes: usize,
    fuel_yield: Option<u64>,
}

impl Limits {
    /// Epoch ticks of about 1 ms; one more, because the current tick is partly over.
    fn deadline(self) -> u64 {
        self.timeout_ms.min(u64::MAX / 2) + 1
    }

    fn store(self) -> StoreLimits {
        StoreLimitsBuilder::new()
            .memory_size(self.max_memory_bytes)
            .memories(1)
            .tables(MAX_TABLES)
            .table_elements(MAX_TABLE_ELEMENTS)
            .instances(1)
            .build()
    }

    fn error(self, step: &str, error: wasmtime::Error) -> Error {
        if matches!(error.downcast_ref::<Trap>(), Some(Trap::Interrupt)) {
            return Error::TimeoutError(format!(
                "WASM {step} exceeded timeout ({} ms)",
                self.timeout_ms
            ));
        }
        Error::TransformError(format!("WASM {step} failed: {error:#}"))
    }
}

/// Advance the epoch about every millisecond for as long as the engine exists. The epoch
/// is what interrupts a guest that does not return.
///
/// A thread, because a guest call occupies the thread it runs on: on a current-thread
/// runtime an async ticker would wait for the very guest it has to interrupt.
fn start_epoch_ticker(engine: &Engine) -> Result<()> {
    let engine = engine.weak();
    std::thread::Builder::new()
        .name("rustcdc-wasm-epoch".to_string())
        .spawn(move || {
            while let Some(engine) = engine.upgrade() {
                engine.increment_epoch();
                drop(engine);
                std::thread::sleep(Duration::from_millis(1));
            }
        })?;
    Ok(())
}

impl Guest {
    fn compile(module_bytes: &[u8], config: &WasmConfig) -> Result<Self> {
        let refused = |what: &str, error: wasmtime::Error| {
            Error::ConfigError(format!("failed to {what}: {error:#}"))
        };
        let fuel_yield = config.fuel_async_yield_interval.filter(|&n| n > 0);

        let mut engine_config = Config::new();
        engine_config.epoch_interruption(true);
        engine_config.consume_fuel(fuel_yield.is_some());
        let engine = Engine::new(&engine_config)
            .map_err(|error| refused("create the WASM engine", error))?;
        let module = Module::new(&engine, module_bytes)
            .map_err(|error| refused("compile the WASM module", error))?;

        let mut linker = Linker::new(&engine);
        linker
            .func_wrap(
                "env",
                "log",
                |_: Caller<'_, StoreLimits>, _level: i32, _ptr: i32, _len: i32| {},
            )
            .and_then(|linker| {
                linker.func_wrap(
                    "env",
                    "get_metric",
                    |_: Caller<'_, StoreLimits>, _ptr: i32| -> i64 { 0 },
                )
            })
            .and_then(|linker| {
                linker.func_wrap(
                    "env",
                    "record_metric",
                    |_: Caller<'_, StoreLimits>, _ptr: i32, _value: i64| {},
                )
            })
            .map_err(|error| refused("bind the host functions", error))?;
        let pre = linker
            .instantiate_pre(&module)
            .map_err(|error| refused("link the WASM module", error))?;

        // Instantiation runs guest code too, so the ticker has to be running before it.
        start_epoch_ticker(&engine)?;
        Ok(Self {
            engine,
            pre,
            limits: Limits {
                timeout_ms: config.timeout_ms,
                max_memory_bytes: config.max_memory_bytes,
                fuel_yield,
            },
            init_payload: serde_json::to_vec(&serde_json::json!({
                "timeout_ms": config.timeout_ms,
                "memory_limit_mb": config.max_memory_bytes.div_ceil(1024 * 1024),
                "max_memory_bytes": config.max_memory_bytes,
                "max_event_bytes": config.max_event_bytes,
            }))?,
        })
    }

    fn instantiate(&self) -> Result<GuestInstance> {
        self.try_instantiate()
            .map_err(|error| Error::ConfigError(format!("WASM module refused: {error:#}")))
    }

    fn try_instantiate(&self) -> wasmtime::Result<GuestInstance> {
        let mut store = Store::new(&self.engine, self.limits.store());
        store.limiter(|limits| limits);
        // Before instantiating: a new store's deadline has already passed, and both a data
        // segment and a `start` function check it.
        store.set_epoch_deadline(self.limits.deadline());
        if self.limits.fuel_yield.is_some() {
            store.set_fuel(u64::MAX)?;
        }

        let instance = self.pre.instantiate(&mut store).map_err(|error| {
            error.context(format!(
                "instantiation failed under max_memory_bytes = {}",
                self.limits.max_memory_bytes
            ))
        })?;
        let reported = instance
            .get_typed_func::<(), i32>(&mut store, "rustcdc_abi_version")?
            .call(&mut store, ())?;
        if reported != ABI_VERSION {
            wasmtime::bail!(
                "WASM module reports ABI version {reported} but host requires {ABI_VERSION}. \
                 Rebuild the module against the rustcdc WASM ABI documentation."
            );
        }

        let mut guest = GuestInstance {
            memory: instance
                .get_memory(&mut store, "memory")
                .ok_or_else(|| wasmtime::Error::msg("no memory export"))?,
            alloc: instance.get_typed_func(&mut store, "alloc")?,
            dealloc: instance.get_typed_func(&mut store, "dealloc")?,
            transform: instance.get_typed_func(&mut store, "transform")?,
            shutdown: optional_func(&mut store, &instance, "shutdown")?,
            limits: self.limits,
            store,
        };
        if let Some(init) = optional_func(&mut guest.store, &instance, "init")? {
            guest.init(&init, &self.init_payload)?;
        }
        // Last, because from here on the store accepts only async calls.
        if let Some(interval) = self.limits.fuel_yield {
            guest.store.fuel_async_yield_interval(Some(interval))?;
        }
        Ok(guest)
    }
}

/// One sandboxed instance: its own linear memory, limits and time budget.
struct GuestInstance {
    store: Store<StoreLimits>,
    memory: Memory,
    alloc: TypedFunc<i32, i32>,
    dealloc: TypedFunc<(i32, i32), ()>,
    /// Packed `(out_ptr << 32) | out_len`; 0 drops the event.
    transform: TypedFunc<(i32, i32), i64>,
    shutdown: Option<TypedFunc<(), i32>>,
    limits: Limits,
}

impl GuestInstance {
    fn arm(&mut self) -> wasmtime::Result<()> {
        self.store.set_epoch_deadline(self.limits.deadline());
        if self.limits.fuel_yield.is_some() {
            self.store.set_fuel(u64::MAX)?;
        }
        Ok(())
    }

    /// Synchronous: it runs while the module loads or an instance is rebuilt.
    fn init(&mut self, init: &TypedFunc<(i32, i32), i32>, payload: &[u8]) -> wasmtime::Result<()> {
        self.arm()?;
        let len = i32::try_from(payload.len())?;
        let ptr = self.alloc.call(&mut self.store, len)?;
        if ptr <= 0 {
            wasmtime::bail!("alloc returned invalid pointer {ptr} (address 0 is reserved)");
        }
        self.memory.write(&mut self.store, ptr as usize, payload)?;
        let status = init.call(&mut self.store, (ptr, len))?;
        self.dealloc.call(&mut self.store, (ptr, len))?;
        if status != 0 {
            wasmtime::bail!("WASM init returned non-zero status: {status}");
        }
        Ok(())
    }

    async fn transform(&mut self, input: &[u8]) -> Result<Option<Event>> {
        let limits = self.limits;
        let yields = limits.fuel_yield.is_some();
        let failed = |step: &'static str| move |error| limits.error(step, error);

        self.arm().map_err(failed("transform"))?;
        let len = i32::try_from(input.len()).map_err(|_| {
            Error::TransformError(format!("WASM input length exceeds i32: {}", input.len()))
        })?;
        let ptr = run(&mut self.store, &self.alloc, yields, len)
            .await
            .map_err(failed("alloc"))?;
        if ptr <= 0 {
            return Err(Error::TransformError(format!(
                "WASM alloc returned invalid pointer {ptr} (address 0 is reserved): the guest \
                 is out of memory, or its allocator is broken"
            )));
        }
        self.memory
            .write(&mut self.store, ptr as usize, input)
            .map_err(|error| {
                Error::TransformError(format!("WASM alloc returned an unusable region: {error}"))
            })?;

        let packed = run(&mut self.store, &self.transform, yields, (ptr, len))
            .await
            .map_err(failed("transform"))?;
        run(&mut self.store, &self.dealloc, yields, (ptr, len))
            .await
            .map_err(failed("dealloc"))?;
        if packed == 0 {
            return Ok(None);
        }

        let (out_ptr, out_len) = ((packed >> 32) as i32, packed as i32);
        let event = decode_output(self.memory.data(&self.store), out_ptr, out_len)?;
        // The time spent decoding was the host's, not the guest's.
        self.arm().map_err(failed("dealloc"))?;
        run(&mut self.store, &self.dealloc, yields, (out_ptr, out_len))
            .await
            .map_err(failed("dealloc"))?;
        Ok(Some(event))
    }

    async fn shutdown(&mut self) -> Result<()> {
        let Some(shutdown) = self.shutdown.clone() else {
            return Ok(());
        };
        let limits = self.limits;
        let failed = |error| limits.error("shutdown", error);
        self.arm().map_err(failed)?;
        let status = run(&mut self.store, &shutdown, limits.fuel_yield.is_some(), ())
            .await
            .map_err(failed)?;
        if status != 0 {
            return Err(Error::StateError(format!(
                "WASM shutdown returned non-zero status: {status}"
            )));
        }
        Ok(())
    }
}

/// Call into the guest.
///
/// An async call runs the guest on a stack of its own, so that it can be suspended there.
/// Setting that up costs more than a small guest does, and only a guest that yields needs
/// it: without a fuel interval nothing suspends the call, and it runs on the caller's stack,
/// of which wasmtime lets it use 512 KiB before it traps.
async fn run<Params, Results>(
    store: &mut Store<StoreLimits>,
    func: &TypedFunc<Params, Results>,
    yields: bool,
    params: Params,
) -> wasmtime::Result<Results>
where
    Params: WasmParams + Sync,
    Results: WasmResults + Sync,
{
    if yields {
        func.call_async(store, params).await
    } else {
        func.call(store, params)
    }
}

/// Decode the guest's output where it lies: the slice bound is the check on the pointer
/// and length the guest chose, and nothing is allocated from them.
fn decode_output(memory: &[u8], ptr: i32, len: i32) -> Result<Event> {
    let region = match (usize::try_from(ptr), usize::try_from(len)) {
        (Ok(ptr), Ok(len)) if ptr > 0 && len > 0 => {
            ptr.checked_add(len).and_then(|end| memory.get(ptr..end))
        }
        _ => None,
    };
    let region = region.ok_or_else(|| {
        Error::TransformError(format!(
            "WASM transform returned an invalid output region (pointer {ptr}, length {len})"
        ))
    })?;
    serde_json::from_slice(region).map_err(|error| {
        // serde quotes the offending value, which can be column data, and this text goes to
        // logs and the dead-letter queue. A missing field names only the envelope's field.
        let detail = Some(error.to_string())
            .filter(|text| text.starts_with("missing field"))
            .unwrap_or_else(|| {
                format!(
                    "{:?} error at line {} column {}",
                    error.classify(),
                    error.line(),
                    error.column()
                )
            });
        Error::TransformError(format!(
            "WASM transform output is not canonical Event JSON: {detail}"
        ))
    })
}

/// `Ok(None)` when the module does not export `name`.
fn optional_func<Params: WasmParams, Results: WasmResults>(
    store: &mut Store<StoreLimits>,
    instance: &Instance,
    name: &str,
) -> wasmtime::Result<Option<TypedFunc<Params, Results>>> {
    match instance.get_export(&mut *store, name) {
        Some(_) => instance.get_typed_func(store, name).map(Some),
        None => Ok(None),
    }
}

fn validate_wasm_config(config: &WasmConfig) -> Result<()> {
    let refuse = |message: String| Err(Error::ConfigError(message));
    for (name, value) in [
        ("timeout_ms", config.timeout_ms),
        ("max_memory_bytes", config.max_memory_bytes as u64),
        ("max_event_bytes", config.max_event_bytes as u64),
        ("instance_pool_size", config.instance_pool_size as u64),
    ] {
        if value == 0 {
            return refuse(format!("WASM {name} must be greater than zero"));
        }
    }
    if config.max_event_bytes > config.max_memory_bytes {
        return refuse(format!(
            "WASM max_event_bytes ({}) must not exceed max_memory_bytes ({})",
            config.max_event_bytes, config.max_memory_bytes
        ));
    }
    if config.module_path.as_os_str().is_empty() {
        return refuse("WASM module path must not be empty".to_string());
    }
    if !config.module_path.exists() {
        return refuse(format!(
            "WASM module does not exist: {}",
            config.module_path.display()
        ));
    }
    if !is_wasm_extension(&config.module_path) {
        return refuse(format!(
            "WASM module path must end with .wasm: {}",
            config.module_path.display()
        ));
    }
    Ok(())
}

fn is_wasm_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("wasm"))
}

#[derive(Clone, Debug)]
struct FunctionSig {
    params: Vec<ValType>,
    results: Vec<ValType>,
}

fn validate_wasm_contract(module_bytes: &[u8]) -> Result<()> {
    let mut type_sigs: Vec<FunctionSig> = Vec::new();
    let mut function_type_indices: Vec<u32> = Vec::new();
    let mut exported_funcs: std::collections::HashMap<String, u32> =
        std::collections::HashMap::new();
    let mut exported_memories: HashSet<String> = HashSet::new();

    for payload in Parser::new(0).parse_all(module_bytes) {
        let payload =
            payload.map_err(|error| Error::ConfigError(format!("invalid wasm module: {error}")))?;

        match payload {
            Payload::TypeSection(types) => {
                for entry in types.into_iter_err_on_gc_types() {
                    let func_ty = entry.map_err(|error| {
                        Error::ConfigError(format!("invalid wasm type section entry: {error}"))
                    })?;
                    type_sigs.push(FunctionSig {
                        params: func_ty.params().to_vec(),
                        results: func_ty.results().to_vec(),
                    });
                }
            }
            Payload::ImportSection(imports) => {
                for entry in imports.into_imports() {
                    let import = entry.map_err(|error| {
                        Error::ConfigError(format!("invalid wasm import entry: {error}"))
                    })?;

                    if import.module != "env" {
                        return Err(Error::ConfigError(format!(
                            "WASM import from unsupported module '{}.{}'",
                            import.module, import.name
                        )));
                    }

                    let allowed = matches!(import.name, "log" | "get_metric" | "record_metric");
                    if !allowed {
                        return Err(Error::ConfigError(format!(
                            "WASM static analysis rejected forbidden host import: {}.{}",
                            import.module, import.name
                        )));
                    }

                    if let TypeRef::Func(type_index) = import.ty {
                        function_type_indices.push(type_index);
                    }
                }
            }
            Payload::FunctionSection(functions) => {
                for type_index in functions {
                    function_type_indices.push(type_index.map_err(|error| {
                        Error::ConfigError(format!("invalid wasm function section entry: {error}"))
                    })?);
                }
            }
            Payload::ExportSection(exports) => {
                for entry in exports {
                    let export = entry.map_err(|error| {
                        Error::ConfigError(format!("invalid wasm export entry: {error}"))
                    })?;

                    match export.kind {
                        ExternalKind::Func => {
                            exported_funcs.insert(export.name.to_string(), export.index);
                        }
                        ExternalKind::Memory => {
                            exported_memories.insert(export.name.to_string());
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }

    let required_func_exports = ["alloc", "dealloc", "transform", "rustcdc_abi_version"];
    for name in required_func_exports {
        if !exported_funcs.contains_key(name) {
            return Err(Error::ConfigError(format!(
                "WASM module missing required export '{name}'. \
                 See the rustcdc WASM ABI documentation."
            )));
        }
    }

    if !exported_memories.contains("memory") {
        return Err(Error::ConfigError(
            "WASM module missing required memory export 'memory'".to_string(),
        ));
    }

    validate_export_signature(
        "alloc",
        &exported_funcs,
        &function_type_indices,
        &type_sigs,
        &[ValType::I32],
        &[ValType::I32],
    )?;
    // transform(ptr: i32, len: i32) -> i64  (packed out_ptr<<32 | out_len)
    validate_export_signature(
        "transform",
        &exported_funcs,
        &function_type_indices,
        &type_sigs,
        &[ValType::I32, ValType::I32],
        &[ValType::I64],
    )?;
    // dealloc(ptr: i32, size: i32)
    validate_export_signature(
        "dealloc",
        &exported_funcs,
        &function_type_indices,
        &type_sigs,
        &[ValType::I32, ValType::I32],
        &[],
    )?;
    // rustcdc_abi_version() -> i32
    validate_export_signature(
        "rustcdc_abi_version",
        &exported_funcs,
        &function_type_indices,
        &type_sigs,
        &[],
        &[ValType::I32],
    )?;

    if exported_funcs.contains_key("init") {
        validate_export_signature(
            "init",
            &exported_funcs,
            &function_type_indices,
            &type_sigs,
            &[ValType::I32, ValType::I32],
            &[ValType::I32],
        )?;
    }

    if exported_funcs.contains_key("shutdown") {
        validate_export_signature(
            "shutdown",
            &exported_funcs,
            &function_type_indices,
            &type_sigs,
            &[],
            &[ValType::I32],
        )?;
    }

    Ok(())
}

fn validate_export_signature(
    name: &str,
    exported_funcs: &std::collections::HashMap<String, u32>,
    function_type_indices: &[u32],
    type_sigs: &[FunctionSig],
    expected_params: &[ValType],
    expected_results: &[ValType],
) -> Result<()> {
    let function_index = exported_funcs
        .get(name)
        .copied()
        .ok_or_else(|| Error::ConfigError(format!("missing required export '{name}'")))?;

    let type_index = function_type_indices
        .get(function_index as usize)
        .copied()
        .ok_or_else(|| {
            Error::ConfigError(format!(
                "WASM export '{name}' references out-of-range function index {function_index}"
            ))
        })?;

    let sig = type_sigs.get(type_index as usize).ok_or_else(|| {
        Error::ConfigError(format!(
            "WASM export '{name}' references unknown type index {type_index}"
        ))
    })?;

    if sig.params.as_slice() != expected_params || sig.results.as_slice() != expected_results {
        return Err(Error::ConfigError(format!(
            "WASM export '{name}' has invalid signature"
        )));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::{Operation, SourceMetadata};

    fn event() -> Event {
        Event::builder("users", Operation::Insert)
            .schema("public")
            .after(json!({"id": 1, "name": "alice"}))
            .source(SourceMetadata::new("test", "1", 1))
            .ts(1)
            .primary_key(["id"])
            .build()
    }

    /// A conformant module around `transform`'s body, with `extra` at module level.
    fn wat(extra: &str, body: &str) -> String {
        format!(
            r#"(module
                (memory (export "memory") 2)
                (global $heap (mut i32) (i32.const 8))
                {extra}
                (func (export "alloc") (param $len i32) (result i32)
                    (local $ptr i32)
                    global.get $heap
                    local.tee $ptr
                    local.get $len
                    i32.add
                    global.set $heap
                    local.get $ptr)
                (func (export "dealloc") (param i32) (param i32))
                (func (export "rustcdc_abi_version") (result i32) i32.const 2)
                (func (export "transform") (param $ptr i32) (param $len i32) (result i64)
                    {body}))"#
        )
    }

    const DROP: &str = "i64.const 0";
    const ECHO: &str = "(i64.or (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32)) \
                        (i64.extend_i32_u (local.get $len)))";

    fn load(wat: &str, config: WasmConfig) -> Result<WasmRuntime> {
        let dir = tempfile::tempdir().expect("tempdir");
        let module_path = dir.path().join("module.wasm");
        std::fs::write(&module_path, wat::parse_str(wat).expect("valid WAT")).expect("write");
        WasmRuntime::new_with_config(WasmConfig {
            module_path,
            ..config
        })
    }

    fn refusal(wat: &str) -> String {
        match load(wat, WasmConfig::default()) {
            Err(Error::ConfigError(message)) => message,
            other => panic!("expected a configuration error, got {other:?}"),
        }
    }

    /// wasmtime checks the epoch deadline while initialising a data segment, and every
    /// module a real toolchain produces carries one.
    #[tokio::test]
    async fn a_module_with_a_data_segment_loads_in_every_instance() {
        let wat = wat(r#"(data (i32.const 65536) "rodata")"#, ECHO);
        let config = WasmConfig {
            instance_pool_size: 4,
            ..WasmConfig::default()
        };
        let runtime = load(&wat, config).expect("loads");
        assert!(runtime.module_size_bytes() > 0);
        assert!(matches!(
            runtime.transform(&event()).await,
            Ok(TransformResult::Ok(_))
        ));
    }

    #[test]
    fn a_module_outside_the_contract_is_refused() {
        let no_version = wat("", DROP).replace("rustcdc_abi_version", "other");
        assert!(refusal(&no_version).contains("missing required"));

        let host_import = wat("", DROP).replace(
            "(module",
            r#"(module (import "env" "fd_write" (func (param i32) (result i32)))"#,
        );
        assert!(refusal(&host_import).contains("forbidden host import"));

        let failing_init = r#"(func (export "init") (param i32 i32) (result i32) i32.const 7)"#;
        assert!(refusal(&wat(failing_init, DROP)).contains("non-zero status: 7"));
    }

    #[test]
    fn contradictory_limits_are_refused() {
        for config in [
            WasmConfig {
                timeout_ms: 0,
                ..WasmConfig::default()
            },
            WasmConfig {
                instance_pool_size: 0,
                ..WasmConfig::default()
            },
            WasmConfig {
                max_event_bytes: DEFAULT_WASM_MAX_MEMORY_BYTES + 1,
                ..WasmConfig::default()
            },
        ] {
            assert!(matches!(
                load(&wat("", DROP), config),
                Err(Error::ConfigError(_))
            ));
        }
    }

    /// The guest traps if `memory.grow` succeeds, so a limiter that is no longer installed
    /// fails this test.
    #[tokio::test]
    async fn memory_grow_past_the_limit_is_refused_inside_the_guest() {
        let body = "(if (i32.ne (memory.grow (i32.const 600)) (i32.const -1)) (then unreachable))
                    i64.const 0";
        let runtime = load(&wat("", body), WasmConfig::default()).expect("loads");
        assert!(matches!(
            runtime.transform(&event()).await,
            Ok(TransformResult::Filtered)
        ));
    }

    /// The guest runs on the caller's stack, where overflowing it would end the process.
    #[test]
    fn endless_recursion_is_an_error_on_a_small_thread() {
        let extra = "(func $deep (param i64) (result i64) \
                     (i64.add (call $deep (i64.add (local.get 0) (i64.const 1))) (local.get 0)))";
        let runtime = load(
            &wat(extra, "(call $deep (i64.const 0))"),
            WasmConfig::default(),
        )
        .expect("loads");
        // Half of what a tokio worker gets.
        std::thread::Builder::new()
            .stack_size(1024 * 1024)
            .spawn(move || {
                let executor = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .expect("tokio runtime");
                let error = executor
                    .block_on(runtime.transform(&event()))
                    .expect_err("a guest that never returns");
                assert!(error.to_string().contains("stack"), "{error}");
            })
            .expect("spawn")
            .join()
            .expect("the thread survives the guest");
    }

    /// With a fuel interval the guest gives the executor turns while it runs, and the time
    /// budget still ends it. Without one the other task would first run after the timeout.
    #[tokio::test]
    async fn a_yielding_guest_shares_the_executor_and_still_times_out() {
        let config = WasmConfig {
            timeout_ms: 100,
            fuel_async_yield_interval: Some(10_000),
            ..WasmConfig::default()
        };
        let spin = "(loop $l (br $l)) i64.const 0";
        let runtime = load(&wat("", spin), config.clone()).expect("loads");
        let turns = std::cell::Cell::new(0_u32);
        let event = event();
        let error = tokio::select! {
            result = runtime.transform(&event) => result.expect_err("spins for ever"),
            () = async { loop { turns.set(turns.get() + 1); tokio::task::yield_now().await } } => unreachable!(),
        };
        assert!(matches!(error, Error::TimeoutError(_)), "{error}");
        assert!(turns.get() > 10, "the other task got {} turns", turns.get());

        let runtime = load(&wat("", ECHO), config).expect("loads");
        for _ in 0..2 {
            assert!(matches!(
                runtime.transform(&event).await,
                Ok(TransformResult::Ok(_))
            ));
        }
    }

    #[tokio::test]
    async fn every_outcome_is_counted() {
        // Drops inserts of up to 400 bytes, spins past that.
        let body = "(if (i32.gt_u (local.get $len) (i32.const 400)) (then (loop $l (br $l))))
                    i64.const 0";
        let config = WasmConfig {
            timeout_ms: 5,
            ..WasmConfig::default()
        };
        let runtime = load(&wat("", body), config).expect("loads");
        runtime.transform(&event()).await.expect("dropped");
        let mut large = event();
        large.after = Some(json!({"id": 1, "blob": "x".repeat(400)}));
        assert!(matches!(
            runtime.transform(&large).await,
            Err(Error::TimeoutError(_))
        ));

        let metrics = runtime.metrics();
        assert_eq!(metrics.transform_total, 2);
        assert_eq!(metrics.filtered_total, 1);
        assert_eq!(metrics.transform_error_total, 1);
        assert_eq!(metrics.timeout_total, 1);
        assert_eq!(metrics.instance_pool_size, 1);
        assert_eq!(metrics.instance_pool_peak_in_use, 1);
    }

    /// `init` arms the guest and `transform` disarms it by trapping, so the second event
    /// succeeds only on an instance that was rebuilt and initialised again.
    #[tokio::test]
    async fn a_rebuilt_instance_runs_init_again() {
        let extra = r#"(global $ready (mut i32) (i32.const 0))
            (func (export "init") (param i32 i32) (result i32)
                (global.set $ready (i32.const 1)) i32.const 0)"#;
        let body = "(if (i32.eqz (global.get $ready)) (then unreachable))
                    (if (i32.gt_u (local.get $len) (i32.const 400))
                        (then (global.set $ready (i32.const 0)) unreachable))
                    i64.const 0";
        let runtime = load(&wat(extra, body), WasmConfig::default()).expect("loads");
        let mut poison = event();
        poison.after = Some(json!({"id": 1, "blob": "x".repeat(400)}));
        runtime.transform(&poison).await.expect_err("traps");
        runtime.transform(&event()).await.expect("a fresh instance");
        runtime.shutdown().await.expect("shutdown");
        runtime
            .transform(&event())
            .await
            .expect("usable after shutdown");
    }

    /// The guest puts a column value where the envelope expects a number.
    #[tokio::test]
    async fn an_undecodable_output_does_not_quote_the_row() {
        let output = r#"{\22ts\22:\22secret-value\22}"#;
        let extra = format!(r#"(data (i32.const 65536) "{output}")"#);
        let body = "i64.const 0x0001000000000015";
        let runtime = load(&wat(&extra, body), WasmConfig::default()).expect("loads");
        let error = runtime
            .transform(&event())
            .await
            .expect_err("not an event")
            .to_string();
        assert!(error.contains("not canonical Event JSON"), "{error}");
        assert!(!error.contains("secret-value"), "{error}");
    }
}
