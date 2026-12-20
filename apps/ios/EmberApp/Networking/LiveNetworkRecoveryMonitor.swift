import Foundation
import Network

/// Emits recovery ticks when the device network path becomes satisfied after being unavailable or
/// after switching active interfaces (for example, Wi-Fi/Cellular handoff or VPN reconnection).
///
/// The initial `NWPathMonitor` snapshot is used purely as a baseline and never emits a tick, so
/// starting observation never triggers a redundant request on an already-connected launch.
/// Rapid interface bursts (such as Wi-Fi + VPN tunnel transitions) are coalesced by a short
/// debounce window before yielding.
enum LiveNetworkRecoveryMonitor {
    static let defaultDebounceInterval: TimeInterval = 0.3

    struct PathSnapshot: Equatable, Sendable {
        let isSatisfied: Bool
        let interfaceSignature: String

        init(path: NWPath) {
            self.isSatisfied = path.status == .satisfied
            self.interfaceSignature = path.availableInterfaces
                .map { "\($0.type.signatureToken):\($0.name)" }
                .sorted()
                .joined(separator: ",")
        }

        init(isSatisfied: Bool, interfaceSignature: String) {
            self.isSatisfied = isSatisfied
            self.interfaceSignature = interfaceSignature
        }

        static func shouldEmitRecovery(previous: PathSnapshot?, current: PathSnapshot) -> Bool {
            guard let previous, current.isSatisfied else { return false }
            return !previous.isSatisfied || previous.interfaceSignature != current.interfaceSignature
        }
    }

    static func makeStream(debounceInterval: TimeInterval = defaultDebounceInterval) -> AsyncStream<Void> {
        AsyncStream { continuation in
            let monitor = NWPathMonitor()
            let queue = DispatchQueue(label: "ai.kairo.network-recovery", qos: .utility)
            var previous: PathSnapshot?
            var pendingEmit: DispatchWorkItem?
            var isTerminated = false

            monitor.pathUpdateHandler = { path in
                guard !isTerminated else { return }
                let current = PathSnapshot(path: path)
                let shouldEmit = PathSnapshot.shouldEmitRecovery(previous: previous, current: current)
                previous = current

                if !current.isSatisfied {
                    pendingEmit?.cancel()
                    pendingEmit = nil
                    return
                }
                guard shouldEmit else { return }

                pendingEmit?.cancel()
                if debounceInterval <= 0 {
                    continuation.yield(())
                    return
                }
                let workItem = DispatchWorkItem {
                    guard !isTerminated else { return }
                    pendingEmit = nil
                    continuation.yield(())
                }
                pendingEmit = workItem
                queue.asyncAfter(deadline: .now() + debounceInterval, execute: workItem)
            }

            continuation.onTermination = { _ in
                queue.async {
                    isTerminated = true
                    pendingEmit?.cancel()
                    pendingEmit = nil
                }
                monitor.cancel()
            }

            monitor.start(queue: queue)
        }
    }
}

private extension NWInterface.InterfaceType {
    var signatureToken: String {
        switch self {
        case .wifi: "wifi"
        case .cellular: "cellular"
        case .wiredEthernet: "ethernet"
        case .loopback: "loopback"
        case .other: "other"
        @unknown default: "unknown"
        }
    }
}
