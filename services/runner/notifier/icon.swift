// Draws CoderHelm's mark as the notifier's macOS app icon, on Apple's macOS
// icon grid: on a 1024 canvas, an 824 x 824 rounded rectangle centered
// (100 px margin) with continuous corners of radius 185, filled black, the
// brand favicon's three white slashes (coderhelm's public/favicon.svg, a
// 32 grid) scaled onto that rectangle as they sit on the favicon's square,
// and transparent outside. macOS doesn't mask app icons, so the shape is
// drawn here. Every size iconutil wants is drawn at its own pixel size so
// small ones stay sharp.
//
//   swift icon.swift <folder>.iconset [--svg <file>]
//
// build.sh turns the folder into AppIcon.icns with iconutil. --svg also
// writes the same shape as an SVG, a reference another renderer can draw.

import AppKit

let args = CommandLine.arguments
let out = args.count > 1 ? args[1] : "AppIcon.iconset"
try? FileManager.default.createDirectory(atPath: out, withIntermediateDirectories: true)

// The grid, on a 1024 canvas.
let margin: CGFloat = 100, side: CGFloat = 824, radius: CGFloat = 185

// The three slashes, as in favicon.svg (viewBox 0 0 32 32, y down).
let slashes: [[(CGFloat, CGFloat)]] = [
    [(6.5, 26), (9.75, 26), (14, 6), (10.75, 6)],
    [(12.25, 26), (15.5, 26), (19.75, 6), (16.5, 6)],
    [(18, 26), (21.25, 26), (25.5, 6), (22.25, 6)],
]

/// One step of a path on the 1024 canvas, y down.
enum Step {
    case move(CGPoint), line(CGPoint), curve(CGPoint, CGPoint, CGPoint), close
}

/// The continuous-corner rounded rectangle (the shape macOS draws for app
/// icons): each corner eases out of the straight edge through a curve, a
/// circular arc and a curve again, smoothing 0.6 (the construction in
/// "Desperately seeking squircles", Figma), so no point of the outline
/// bends sharply.
func shape() -> [Step] {
    let r = radius, smooth: CGFloat = 0.6
    let rad = { (deg: CGFloat) in deg * .pi / 180 }
    let p = (1 + smooth) * r
    let arcMeasure = 90 * (1 - smooth)
    let arcSection = sin(rad(arcMeasure / 2)) * r * sqrt(2)
    let alpha = (90 - arcMeasure) / 2
    let p3p4 = r * tan(rad(alpha / 2))
    let beta = 45 * smooth
    let c = p3p4 * cos(rad(beta))
    let d = c * tan(rad(beta))
    let b = (p - arcSection - c - d) / 3
    let a = 2 * b
    // The arc, centered (r, r) in corner terms, from t1 down to t0 (t = 90
    // is on the edge coming in, t = 0 on the edge going out).
    let t1 = rad(45 + arcMeasure / 2), t0 = rad(45 - arcMeasure / 2)
    let k = 4 / 3 * tan((t1 - t0) / 4) * r
    let at = { (t: CGFloat) in (r - r * cos(t), r - r * sin(t)) }
    let (s1, s2) = at(t1), (e1, e2) = at(t0)
    // A corner's points, as (along the edge coming in, along the edge going
    // out), from the corner.
    let corner: [(CGFloat, CGFloat)] = [
        (p, 0),
        (p - a, 0), (p - a - b, 0), (s1, s2),
        (s1 - k * sin(t1), s2 + k * cos(t1)), (e1 + k * sin(t0), e2 - k * cos(t0)), (e1, e2),
        (0, p - a - b), (0, p - a), (0, p),
    ]
    let minX = margin, minY = margin, maxX = margin + side, maxY = margin + side
    // Clockwise, y down: each corner, the way back along the edge coming
    // in, and the way along the edge going out.
    let corners: [(CGPoint, CGVector, CGVector)] = [
        (CGPoint(x: maxX, y: minY), CGVector(dx: -1, dy: 0), CGVector(dx: 0, dy: 1)),
        (CGPoint(x: maxX, y: maxY), CGVector(dx: 0, dy: -1), CGVector(dx: -1, dy: 0)),
        (CGPoint(x: minX, y: maxY), CGVector(dx: 1, dy: 0), CGVector(dx: 0, dy: -1)),
        (CGPoint(x: minX, y: minY), CGVector(dx: 0, dy: 1), CGVector(dx: 1, dy: 0)),
    ]
    var steps: [Step] = [.move(CGPoint(x: minX + p, y: minY))]
    for (o, ea, eb) in corners {
        let pt = { (i: Int) -> CGPoint in
            let (u, v) = corner[i]
            return CGPoint(x: o.x + u * ea.dx + v * eb.dx, y: o.y + u * ea.dy + v * eb.dy)
        }
        steps.append(.line(pt(0)))
        steps.append(.curve(pt(1), pt(2), pt(3)))
        steps.append(.curve(pt(4), pt(5), pt(6)))
        steps.append(.curve(pt(7), pt(8), pt(9)))
    }
    steps.append(.close)
    return steps
}

/// A slash corner on the 1024 canvas: the favicon's square is the shape's.
func slash(_ x: CGFloat, _ y: CGFloat) -> CGPoint {
    CGPoint(x: margin + x * side / 32, y: margin + y * side / 32)
}

func png(_ px: Int) -> Data {
    let space = CGColorSpace(name: CGColorSpace.sRGB)!
    let ctx = CGContext(data: nil, width: px, height: px, bitsPerComponent: 8, bytesPerRow: 0,
                        space: space, bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue)!
    ctx.clear(CGRect(x: 0, y: 0, width: px, height: px))
    // 1024 canvas, y down, onto px pixels, y up.
    ctx.translateBy(x: 0, y: CGFloat(px))
    ctx.scaleBy(x: CGFloat(px) / 1024, y: -CGFloat(px) / 1024)
    ctx.beginPath()
    for s in shape() {
        switch s {
        case .move(let p): ctx.move(to: p)
        case .line(let p): ctx.addLine(to: p)
        case .curve(let c1, let c2, let p): ctx.addCurve(to: p, control1: c1, control2: c2)
        case .close: ctx.closePath()
        }
    }
    ctx.setFillColor(CGColor(srgbRed: 0, green: 0, blue: 0, alpha: 1))
    ctx.fillPath()
    ctx.setFillColor(CGColor(srgbRed: 1, green: 1, blue: 1, alpha: 1))
    for poly in slashes {
        ctx.beginPath()
        for (i, (x, y)) in poly.enumerated() {
            if i == 0 { ctx.move(to: slash(x, y)) } else { ctx.addLine(to: slash(x, y)) }
        }
        ctx.closePath()
        ctx.fillPath()
    }
    let rep = NSBitmapImageRep(cgImage: ctx.makeImage()!)
    return rep.representation(using: .png, properties: [:])!
}

/// The same icon as an SVG on the 1024 canvas.
func svg() -> String {
    let f = { (p: CGPoint) in String(format: "%.3f %.3f", p.x, p.y) }
    var d = ""
    for s in shape() {
        switch s {
        case .move(let p): d += "M\(f(p)) "
        case .line(let p): d += "L\(f(p)) "
        case .curve(let c1, let c2, let p): d += "C\(f(c1)) \(f(c2)) \(f(p)) "
        case .close: d += "Z"
        }
    }
    var polys = ""
    for poly in slashes {
        let pts = poly.map { f(slash($0.0, $0.1)).replacingOccurrences(of: " ", with: ",") }
        polys += "<polygon points=\"\(pts.joined(separator: " "))\" fill=\"#fff\"/>"
    }
    return "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 1024 1024\" width=\"1024\" height=\"1024\"><path d=\"\(d)\" fill=\"#000\"/>\(polys)</svg>\n"
}

for base in [16, 32, 128, 256, 512] {
    for scale in [1, 2] {
        let name = scale == 1 ? "icon_\(base)x\(base).png" : "icon_\(base)x\(base)@2x.png"
        try! png(base * scale).write(to: URL(fileURLWithPath: out).appendingPathComponent(name))
    }
}
if let i = args.firstIndex(of: "--svg"), i + 1 < args.count {
    try! svg().write(toFile: args[i + 1], atomically: true, encoding: .utf8)
}
