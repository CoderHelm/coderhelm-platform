// CoderHelm's redaction helper for native UI proof, built on the Mac from
// this source with the Mac's own Swift (Vision, Core Graphics and AVFoundation;
// nothing is downloaded). The runner decides what a text means; this helper
// only reads and paints:
//
//   redact ocr <png>                         one JSON line: [{text,x,y,w,h}] in pixels, top left
//   redact mask <in.png> <out.png> <json>    paints each {x,y,w,h} over, writes a PNG
//   redact frames <video> <seconds> <dir>    writes a frame every <seconds> as f<n>.png
import AppKit
import AVFoundation
import Foundation
import Vision

func fail(_ s: String) -> Never {
    FileHandle.standardError.write((s + "\n").data(using: .utf8)!)
    exit(2)
}

func load(_ path: String) -> CGImage {
    guard let src = CGImageSourceCreateWithURL(URL(fileURLWithPath: path) as CFURL, nil),
          let img = CGImageSourceCreateImageAtIndex(src, 0, nil) else { fail("can't read \(path)") }
    return img
}

func save(_ img: CGImage, _ path: String) {
    guard let dest = CGImageDestinationCreateWithURL(URL(fileURLWithPath: path) as CFURL, "public.png" as CFString, 1, nil) else { fail("can't write \(path)") }
    CGImageDestinationAddImage(dest, img, nil)
    if !CGImageDestinationFinalize(dest) { fail("can't write \(path)") }
}

func ocr(_ img: CGImage) -> [[String: Any]] {
    let req = VNRecognizeTextRequest()
    req.recognitionLevel = .accurate
    req.usesLanguageCorrection = false
    let handler = VNImageRequestHandler(cgImage: img, options: [:])
    do { try handler.perform([req]) } catch { fail("the text couldn't be read: \(error)") }
    let w = Double(img.width), h = Double(img.height)
    var out: [[String: Any]] = []
    for o in req.results ?? [] {
        guard let c = o.topCandidates(1).first else { continue }
        let b = o.boundingBox
        out.append([
            "text": c.string,
            "x": b.minX * w, "y": (1 - b.maxY) * h,
            "w": b.width * w, "h": b.height * h,
        ])
    }
    return out
}

let args = CommandLine.arguments
guard args.count >= 3 else { fail("usage: redact ocr|mask|frames ...") }
switch args[1] {
case "ocr":
    let data = try! JSONSerialization.data(withJSONObject: ocr(load(args[2])))
    print(String(data: data, encoding: .utf8)!)
case "mask":
    guard args.count == 5 else { fail("usage: redact mask <in> <out> <json>") }
    let img = load(args[2])
    guard let rects = try? JSONSerialization.jsonObject(with: args[4].data(using: .utf8)!) as? [[String: Double]] else { fail("bad boxes") }
    let space = CGColorSpaceCreateDeviceRGB()
    guard let ctx = CGContext(data: nil, width: img.width, height: img.height, bitsPerComponent: 8, bytesPerRow: 0,
                              space: space, bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue) else { fail("no context") }
    let h = Double(img.height)
    ctx.draw(img, in: CGRect(x: 0, y: 0, width: img.width, height: img.height))
    ctx.setFillColor(CGColor(red: 0.12, green: 0.12, blue: 0.14, alpha: 1))
    for r in rects {
        let pad = 4.0
        let x = (r["x"] ?? 0) - pad, y = (r["y"] ?? 0) - pad
        let w = (r["w"] ?? 0) + 2 * pad, hh = (r["h"] ?? 0) + 2 * pad
        ctx.fill(CGRect(x: x, y: h - y - hh, width: w, height: hh))
    }
    guard let outImg = ctx.makeImage() else { fail("no image") }
    save(outImg, args[3])
case "frames":
    guard args.count == 5, let every = Double(args[3]), every > 0 else { fail("usage: redact frames <video> <seconds> <dir>") }
    let asset = AVURLAsset(url: URL(fileURLWithPath: args[2]))
    let gen = AVAssetImageGenerator(asset: asset)
    gen.appliesPreferredTrackTransform = true
    gen.requestedTimeToleranceBefore = .zero
    gen.requestedTimeToleranceAfter = .zero
    let secs = max(CMTimeGetSeconds(asset.duration), 0)
    var t = 0.0, n = 0
    // A very short video still gives its first frame.
    while t < secs || n == 0 && t == 0 {
        if let img = try? gen.copyCGImage(at: CMTime(seconds: t, preferredTimescale: 600), actualTime: nil) {
            save(img, "\(args[4])/f\(n).png")
            n += 1
        }
        t += every
        if n == 0 && t > secs + every { break }
    }
    if n == 0 { fail("no frame could be read") }
    print(n)
default:
    fail("unknown command \(args[1])")
}
