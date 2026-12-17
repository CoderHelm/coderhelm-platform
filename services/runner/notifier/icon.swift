// Draws CoderHelm's mark (the brand favicon: three white slashes on a
// full-bleed black square, coderhelm's public/favicon.svg on a 32 grid) as
// the notifier's icon set: every size iconutil wants, each drawn at its own
// pixel size so small ones stay sharp.
//
//   swift icon.swift <folder>.iconset
//
// build.sh turns the folder into AppIcon.icns with iconutil.

import AppKit

let out = CommandLine.arguments.count > 1 ? CommandLine.arguments[1] : "AppIcon.iconset"
try? FileManager.default.createDirectory(atPath: out, withIntermediateDirectories: true)

// The three slashes, as in favicon.svg (viewBox 0 0 32 32, y down).
let slashes: [[(CGFloat, CGFloat)]] = [
    [(6.5, 26), (9.75, 26), (14, 6), (10.75, 6)],
    [(12.25, 26), (15.5, 26), (19.75, 6), (16.5, 6)],
    [(18, 26), (21.25, 26), (25.5, 6), (22.25, 6)],
]

func png(_ px: Int) -> Data {
    let space = CGColorSpace(name: CGColorSpace.sRGB)!
    let ctx = CGContext(data: nil, width: px, height: px, bitsPerComponent: 8, bytesPerRow: 0,
                        space: space, bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue)!
    let s = CGFloat(px) / 32
    ctx.setFillColor(CGColor(srgbRed: 0, green: 0, blue: 0, alpha: 1))
    ctx.fill(CGRect(x: 0, y: 0, width: px, height: px))
    ctx.setFillColor(CGColor(srgbRed: 1, green: 1, blue: 1, alpha: 1))
    for poly in slashes {
        ctx.beginPath()
        for (i, (x, y)) in poly.enumerated() {
            // CoreGraphics' y goes up.
            let p = CGPoint(x: x * s, y: CGFloat(px) - y * s)
            if i == 0 { ctx.move(to: p) } else { ctx.addLine(to: p) }
        }
        ctx.closePath()
        ctx.fillPath()
    }
    let rep = NSBitmapImageRep(cgImage: ctx.makeImage()!)
    return rep.representation(using: .png, properties: [:])!
}

for base in [16, 32, 128, 256, 512] {
    for scale in [1, 2] {
        let name = scale == 1 ? "icon_\(base)x\(base).png" : "icon_\(base)x\(base)@2x.png"
        try! png(base * scale).write(to: URL(fileURLWithPath: out).appendingPathComponent(name))
    }
}
