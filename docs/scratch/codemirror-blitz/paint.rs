//! Disposable headless Blitz renderer. Each frame is a complete EditorView DOM snapshot.
use std::io;
use std::io::BufRead;
use std::io::Write;
use std::sync::Arc;

use anyrender::ImageRenderer;
use anyrender_vello_cpu::VelloCpuImageRenderer;
use blitz_dom::DocumentConfig;
use blitz_html::HtmlDocument;
use blitz_html::HtmlProvider;
use blitz_traits::shell::ColorScheme;
use blitz_traits::shell::Viewport;
use serde_json::json;

fn main() -> io::Result<()> {
    let mut out = io::stdout().lock();
    for frame in io::stdin().lock().lines() {
        let (width, height, html): (u32, u32, String) = serde_json::from_str(&frame?)?;
        let mut doc = HtmlDocument::from_html(
            &html,
            DocumentConfig {
                viewport: Some(Viewport::new(width, height, 1., ColorScheme::Light)),
                html_parser_provider: Some(Arc::new(HtmlProvider) as _),
                ..Default::default()
            },
        );
        doc.resolve(0.);
        let mut boxes = serde_json::Map::new();
        for id in doc.query_selector_all("[data-box]").unwrap() {
            let node = doc.get_node(id).unwrap();
            let pos = node.absolute_position(0., 0.);
            let size = node.final_layout().size;
            boxes.insert(
                node.attr("data-box".into()).unwrap().to_owned(),
                json!([pos.x, pos.y, size.width, size.height]),
            );
        }
        // For these single-direction, unwrapped rows, Parley's shaped cluster advances
        // give us caret stops. CodeMirror uses UTF-16 offsets, not UTF-8 byte indices.
        let mut lines = Vec::new();
        for id in doc.query_selector_all(".cm-line").unwrap() {
            let node = doc.get_node(id).unwrap();
            let layout = node.final_layout();
            let pos = node.absolute_position(layout.padding.left, 0.);
            let mut stops = vec![(pos.x, 0)];
            if let Some(inline) = &node.element_data().unwrap().inline_layout_data {
                let mut caret_x = pos.x;
                let mut units = 0;
                for line in inline.layout.lines() {
                    for cluster in line.runs().flat_map(|run| run.clusters()) {
                        caret_x += cluster.advance();
                        units += inline.text[cluster.text_range()].encode_utf16().count();
                        stops.push((caret_x, units));
                    }
                }
            }
            lines.push(json!({"y":pos.y,"h":layout.size.height,"stops":stops}));
        }
        let mut pixels = Vec::new();
        VelloCpuImageRenderer::new(width, height).render_to_vec(
            |scene| blitz_paint::paint_scene(scene, &mut doc, 1., width, height, 0, 0),
            &mut pixels,
        );
        let mut image = Vec::new();
        let mut encoder = png::Encoder::new(&mut image, width, height);
        encoder.set_color(png::ColorType::Rgba);
        encoder.set_depth(png::BitDepth::Eight);
        encoder.set_compression(png::Compression::Fast);
        encoder.write_header()?.write_image_data(&pixels)?;
        // One JSON header followed by exactly N bytes. No webview or browser renderer.
        writeln!(
            out,
            "{}",
            json!({"boxes":boxes,"geometry":lines,"length":image.len()})
        )?;
        out.write_all(&image)?;
        out.flush()?;
    }
    Ok(())
}
