# Public API of `clay_dioxus`

Written by `cargo x guardrails api --package clay_dioxus --bless`.

External crates in signatures: none.

## clay_dioxus

```rust
pub use clay_surface::LightDomStylesheets;
pub use clay_surface::MountTemplate;
pub use clay_surface::SurfaceSession;
pub use clay_surface::refuse_fetching_stylesheet;

#[derive(Clone)]
pub struct NativeComponents { /* private fields */ }
impl NativeComponents {
    pub fn new(host: &Host) -> Self;
    pub fn host(&self) -> &Host;
    pub fn publish_surface(
        &self,
        owner: &Instance,
        binding: &str,
        parts: &[String],
        mount_surface: impl Fn(
            Arc<Mount>,
            SurfaceWriter,
            Option<PropsSnapshot>,
        ) -> Result<SurfaceSession, PresentationError> + 'static,
    ) -> Result<(ComponentRef, RenderGuard), AccessError>;
    pub fn attach_surface(
        &self,
        owner: &Instance,
        binding: &str,
        parts: &[String],
        reference: ComponentRef,
        mount_surface: impl Fn(
            Arc<Mount>,
            SurfaceWriter,
            Option<PropsSnapshot>,
        ) -> Result<SurfaceSession, PresentationError> + 'static,
    ) -> RenderGuard;
}
impl PartialEq for NativeComponents;
impl RendererRegistry for NativeComponents;

#[derive(Clone, Copy)]
pub struct NativeInputs(pub Option<Signal<PropsSnapshot>>);

pub struct RenderGuard { /* private fields */ }
impl Drop for RenderGuard;

#[derive(Clone)]
pub struct SurfaceWriter { /* private fields */ }
impl SurfaceWriter {
    pub fn new(mount: Arc<Mount>) -> Self;
    pub fn is_live(&self) -> bool;
    pub fn revision(&self) -> u64;
    pub fn apply(&self, edits: &[Mutation<Target>]) -> Result<u64, PresentationError>;
    pub fn withdraw(&self);
}
impl clay_surface::SurfaceSink<Target> for SurfaceWriter;

pub type Target = MountTarget<ComponentRef>;

pub fn ComponentMount(
    owner: Instance,
    reference: Target,
    components: Option<NativeComponents>,
    children: Option<Element>,
) -> Element;
pub fn UserStylesheet(css: Rc<str>) -> Element;
pub fn mount_stylesheet(css: &str) -> Option<Element>;
```
