// CoderHelm Notifier: the runner's macOS notifications, so they are
// CoderHelm's (its name and icon) and a click opens the notice's signed-in
// page. A notification about a copy the person took over also has two
// buttons; a button only leaves a note for the runner, which checks the run
// again before it does anything.
//
//   coderhelm-notifier --title T --body B --link URL [--group G] [--result F]
//       posts one notification, then quits; with --result, writes what
//       Notification Center answered to F, so the runner acknowledges only
//       what macOS took ({"shown":true,"alert_style":"banner"}, or
//       {"shown":false,"authorization":"denied"}, or an "error");
//       With --buttons open|again and --run ID: "Open Claude" (or "Open
//       again") and "Give it back";
//   coderhelm-notifier --check [--result F]
//       prints the notification permission and quits, without asking;
//       with --result, writes it to F as well
//       ({"authorization":"denied","alert_style":"banner"});
//   coderhelm-notifier --ask [--result F]
//       asks macOS for permission (alert, sound and badge): the first time,
//       macOS shows its prompt and the answer waits for the person; once
//       they answered, it returns at once. Writes the permission as --check
//       does. `coderhelm setup` and `coderhelm notifications fix` run it
//       from the person's own terminal, so the prompt shows while they
//       look.
//
// macOS launches the app again when a notification is clicked after it
// quit; the delegate, set before launch finishes, gets the click and opens
// the link. The permission is written to ~/.coderhelm/state/notifier.json
// ("authorized", "denied", "not_determined", with the alert style) for
// `coderhelm notifications`, the heartbeat and the settings page's "Off in
// macOS" line.

import AppKit
import UserNotifications

func arg(_ name: String) -> String? {
    let a = CommandLine.arguments
    guard let i = a.firstIndex(of: "--" + name), i + 1 < a.count else { return nil }
    return a[i + 1]
}

/// Asked for: alert, sound and badge, the same every time.
let asked: UNAuthorizationOptions = [.alert, .sound, .badge]

/// The runner's own folder.
func stateDir() -> String {
    let home = ProcessInfo.processInfo.environment["CODERHELM_HOME"]
        ?? (NSHomeDirectory() as NSString).appendingPathComponent(".coderhelm")
    return (home as NSString).appendingPathComponent("state")
}

/// The buttons for a copy the person took over. The Mac must be unlocked.
func categories() -> Set<UNNotificationCategory> {
    let back = UNNotificationAction(identifier: "press-back", title: "Give it back",
                                    options: [.authenticationRequired])
    func of(_ id: String, _ title: String) -> UNNotificationCategory {
        let open = UNNotificationAction(identifier: "press-open", title: title,
                                        options: [.authenticationRequired])
        return UNNotificationCategory(identifier: id, actions: [open, back],
                                      intentIdentifiers: [], options: [])
    }
    return [of("open", "Open Claude"), of("again", "Open again")]
}

/// A run id as a file name, or nil.
func runName(_ s: String?) -> String? {
    guard let s = s, !s.isEmpty, s.count <= 80,
          s.range(of: "^[A-Za-z0-9_-]+$", options: .regularExpression) != nil else { return nil }
    return s
}

/// Leaves the press for the runner: an empty file named for the run.
func leavePress(_ action: String, _ run: String) {
    let dir = (stateDir() as NSString).appendingPathComponent("window")
    try? FileManager.default.createDirectory(atPath: dir, withIntermediateDirectories: true,
                                             attributes: [.posixPermissions: 0o700])
    let path = (dir as NSString).appendingPathComponent("\(run).\(action)")
    _ = FileManager.default.createFile(atPath: path, contents: Data(),
                                       attributes: [.posixPermissions: 0o600])
}

func writeStatus(_ s: UNNotificationSettings) {
    let word = statusWord(s.authorizationStatus)
    let style = styleWord(s.alertStyle)
    let dir = stateDir()
    try? FileManager.default.createDirectory(atPath: dir, withIntermediateDirectories: true)
    let at = Int(Date().timeIntervalSince1970)
    let body = "{\"authorization\":\"\(word)\",\"alert_style\":\"\(style)\",\"at\":\(at)}\n"
    try? body.write(toFile: (dir as NSString).appendingPathComponent("notifier.json"),
                    atomically: true, encoding: .utf8)
    if CommandLine.arguments.contains("--check") || CommandLine.arguments.contains("--ask") {
        print(word)
        writeResult(["authorization": word, "alert_style": style, "at": at])
    }
}

func statusWord(_ s: UNAuthorizationStatus) -> String {
    switch s {
    case .authorized, .provisional: return "authorized"
    case .denied: return "denied"
    default: return "not_determined"
    }
}

func styleWord(_ s: UNAlertStyle) -> String {
    switch s {
    case .banner: return "banner"
    case .alert: return "alert"
    default: return "none"
    }
}

/// The answer for the runner, when it asked for one.
func writeResult(_ fields: [String: Any]) {
    guard let path = arg("result") else { return }
    guard let data = try? JSONSerialization.data(withJSONObject: fields) else { return }
    let tmp = path + ".tmp"
    if FileManager.default.createFile(atPath: tmp, contents: data) {
        _ = try? FileManager.default.replaceItemAt(URL(fileURLWithPath: path),
                                                    withItemAt: URL(fileURLWithPath: tmp))
        if !FileManager.default.fileExists(atPath: path) {
            try? FileManager.default.moveItem(atPath: tmp, toPath: path)
        }
    }
}

func openLink(_ link: String) {
    guard let u = URL(string: link), u.scheme == "https" || u.scheme == "http" else { return }
    NSWorkspace.shared.open(u)
}

final class Notifier: NSObject, NSApplicationDelegate, UNUserNotificationCenterDelegate {
    let center = UNUserNotificationCenter.current()

    func applicationWillFinishLaunching(_ n: Notification) {
        center.delegate = self
        center.setNotificationCategories(categories())
    }

    func applicationDidFinishLaunching(_ n: Notification) {
        if CommandLine.arguments.contains("--check") {
            center.getNotificationSettings { s in
                writeStatus(s)
                DispatchQueue.main.async { NSApp.terminate(nil) }
            }
            return
        }
        if CommandLine.arguments.contains("--ask") {
            // macOS's own prompt, the first time; the callback waits for
            // the person's answer.
            center.requestAuthorization(options: asked) { _, _ in
                self.center.getNotificationSettings { s in
                    writeStatus(s)
                    DispatchQueue.main.async { NSApp.terminate(nil) }
                }
            }
            return
        }
        guard let title = arg("title") else {
            // Launched by a click: the response comes to the delegate.
            DispatchQueue.main.asyncAfter(deadline: .now() + 10) { NSApp.terminate(nil) }
            return
        }
        center.requestAuthorization(options: asked) { granted, _ in
            self.center.getNotificationSettings { s in
                writeStatus(s)
                if !granted {
                    writeResult(["shown": false, "authorization": statusWord(s.authorizationStatus)])
                    DispatchQueue.main.async { NSApp.terminate(nil) }
                }
            }
            guard granted else { return }
            let c = UNMutableNotificationContent()
            c.title = title
            c.body = arg("body") ?? ""
            c.threadIdentifier = arg("group") ?? "coderhelm"
            c.userInfo = ["link": arg("link") ?? ""]
            if let run = runName(arg("run")), let kind = arg("buttons") {
                c.categoryIdentifier = kind
                c.userInfo["run"] = run
            }
            let r = UNNotificationRequest(identifier: UUID().uuidString, content: c, trigger: nil)
            self.center.add(r) { error in
                self.center.getNotificationSettings { s in
                    if let e = error {
                        writeResult(["shown": false, "authorization": statusWord(s.authorizationStatus),
                                     "error": e.localizedDescription])
                    } else {
                        writeResult(["shown": true, "alert_style": styleWord(s.alertStyle)])
                    }
                    DispatchQueue.main.asyncAfter(deadline: .now() + 2) { NSApp.terminate(nil) }
                }
            }
        }
    }

    // Shown even when the helper is in front (it never is: no Dock icon).
    func userNotificationCenter(_ c: UNUserNotificationCenter, willPresent n: UNNotification,
                                withCompletionHandler done: @escaping (UNNotificationPresentationOptions) -> Void) {
        done([.banner, .list, .sound])
    }

    // A click: open the signed-in page, then quit. A button: leave the press
    // for the runner.
    func userNotificationCenter(_ c: UNUserNotificationCenter, didReceive r: UNNotificationResponse,
                                withCompletionHandler done: @escaping () -> Void) {
        if r.actionIdentifier == UNNotificationDefaultActionIdentifier,
           let link = r.notification.request.content.userInfo["link"] as? String {
            openLink(link)
        }
        if ["press-open", "press-back"].contains(r.actionIdentifier),
           let run = runName(r.notification.request.content.userInfo["run"] as? String) {
            leavePress(r.actionIdentifier, run)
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
