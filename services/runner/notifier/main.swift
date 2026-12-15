// CoderHelm Notifier: the runner's macOS notifications, so they are
// CoderHelm's (its name and icon) and a click opens the notice's signed-in
// page. A notification never acts: it only opens the page.
//
//   coderhelm-notifier --title T --body B --link URL [--group G]
//       posts one notification, then quits;
//   coderhelm-notifier --check
//       prints the notification permission and quits, without asking.
//
// macOS launches the app again when a notification is clicked after it
// quit; the delegate, set before launch finishes, gets the click and opens
// the link. The permission is written to ~/.coderhelm/state/notifier.json
// ("authorized", "denied", "not_determined") for `coderhelm status` and the
// settings page's "Notifications are off for CoderHelm" line.

import AppKit
import UserNotifications

func arg(_ name: String) -> String? {
    let a = CommandLine.arguments
    guard let i = a.firstIndex(of: "--" + name), i + 1 < a.count else { return nil }
    return a[i + 1]
}

func writeStatus(_ s: UNAuthorizationStatus) {
    let word: String
    switch s {
    case .authorized, .provisional: word = "authorized"
    case .denied: word = "denied"
    default: word = "not_determined"
    }
    let home = ProcessInfo.processInfo.environment["CODERHELM_HOME"]
        ?? (NSHomeDirectory() as NSString).appendingPathComponent(".coderhelm")
    let dir = (home as NSString).appendingPathComponent("state")
    try? FileManager.default.createDirectory(atPath: dir, withIntermediateDirectories: true)
    let body = "{\"authorization\":\"\(word)\"}\n"
    try? body.write(toFile: (dir as NSString).appendingPathComponent("notifier.json"),
                    atomically: true, encoding: .utf8)
    if CommandLine.arguments.contains("--check") { print(word) }
}

func openLink(_ link: String) {
    guard let u = URL(string: link), u.scheme == "https" || u.scheme == "http" else { return }
    NSWorkspace.shared.open(u)
}

final class Notifier: NSObject, NSApplicationDelegate, UNUserNotificationCenterDelegate {
    let center = UNUserNotificationCenter.current()

    func applicationWillFinishLaunching(_ n: Notification) {
        center.delegate = self
    }

    func applicationDidFinishLaunching(_ n: Notification) {
        if CommandLine.arguments.contains("--check") {
            center.getNotificationSettings { s in
                writeStatus(s.authorizationStatus)
                DispatchQueue.main.async { NSApp.terminate(nil) }
            }
            return
        }
        guard let title = arg("title") else {
            // Launched by a click: the response comes to the delegate.
            DispatchQueue.main.asyncAfter(deadline: .now() + 10) { NSApp.terminate(nil) }
            return
        }
        center.requestAuthorization(options: [.alert, .sound]) { granted, _ in
            self.center.getNotificationSettings { s in writeStatus(s.authorizationStatus) }
            guard granted else {
                DispatchQueue.main.async { NSApp.terminate(nil) }
                return
            }
            let c = UNMutableNotificationContent()
            c.title = title
            c.body = arg("body") ?? ""
            c.threadIdentifier = arg("group") ?? "coderhelm"
            c.userInfo = ["link": arg("link") ?? ""]
            let r = UNNotificationRequest(identifier: UUID().uuidString, content: c, trigger: nil)
            self.center.add(r) { _ in
                DispatchQueue.main.asyncAfter(deadline: .now() + 2) { NSApp.terminate(nil) }
            }
        }
    }

    // Shown even when the helper is in front (it never is: no Dock icon).
    func userNotificationCenter(_ c: UNUserNotificationCenter, willPresent n: UNNotification,
                                withCompletionHandler done: @escaping (UNNotificationPresentationOptions) -> Void) {
        done([.banner, .list, .sound])
    }

    // A click: open the signed-in page, then quit.
    func userNotificationCenter(_ c: UNUserNotificationCenter, didReceive r: UNNotificationResponse,
                                withCompletionHandler done: @escaping () -> Void) {
        if r.actionIdentifier == UNNotificationDefaultActionIdentifier,
           let link = r.notification.request.content.userInfo["link"] as? String {
            openLink(link)
        }
        done()
        DispatchQueue.main.asyncAfter(deadline: .now() + 1) { NSApp.terminate(nil) }
    }
}

let app = NSApplication.shared
let notifier = Notifier()
app.delegate = notifier
app.setActivationPolicy(.prohibited)
app.run()
