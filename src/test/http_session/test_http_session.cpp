#include "http_server.hpp"

#include <barrier>
#include <chrono>
#include <iostream>
#include <stdexcept>

using namespace std::chrono_literals;

void require(bool pass, const char* message) {
    if (!pass) throw std::runtime_error(message);
}

tcp::socket connect(net::io_context& io, const WebServer& server) {
    tcp::socket peer(io);
    peer.open(tcp::v4());
    peer.set_option(net::socket_base::receive_buffer_size(8192));
    peer.connect({net::ip::make_address("127.0.0.1"), server.listening_port()});
    return peer;
}

void send(tcp::socket& peer, const std::string& bytes) {
    net::write(peer, net::buffer(bytes));
}

http::response<http::string_body> response(tcp::socket& peer, int expected) {
    beast::flat_buffer buffer;
    http::response<http::string_body> reply;
    http::read(peer, buffer, reply);
    require(reply.result_int() == static_cast<unsigned>(expected), "unexpected status code");
    require(reply[http::field::connection] == "close", "missing Connection: close");
    char byte;
    beast::error_code ec;
    peer.read_some(net::buffer(&byte, 1), ec);
    require(ec == net::error::eof, "expected EOF after response");
    return reply;
}

void request_deadlines() {
    WebServer server("127.0.0.1", 0, true);
    server.set_io_threads(1);
    server.set_max_connections(1);
    server.set_idle_timeout(500ms);
    server.set_read_timeout(500ms);
    server.set_max_body_size_bytes(8);
    server.register_handler("POST", "/echo", [](const auto& request, auto reply, auto, auto, auto) {
        reply(request.body());
    });
    server.start();
    net::io_context io;
    const std::string header = "POST /echo HTTP/1.1\r\nHost: localhost\r\n";
    for (const auto& partial : {std::string(), header, header + "Content-Length: 5\r\n\r\na"}) {
        auto peer = connect(io, server);
        send(peer, partial);
        beast::error_code ec;
        char byte;
        peer.read_some(net::buffer(&byte, 1), ec);
        require(ec == net::error::eof, "expected idle or body deadline");
        // The expired peer is still open locally. Its slot must already be reusable.
        auto replacement = connect(io, server);
        send(replacement, header + "Content-Length: 1\r\n\r\nb");
        require(response(replacement, 200).body() == "b", "replacement request did not complete");
    }
    // Additional header bytes must not extend the first-header deadline. Start the
    // clock at the first byte; an inactivity timer would close ~250 ms later.
    {
        auto peer = connect(io, server);
        const auto start = std::chrono::steady_clock::now();
        send(peer, header);
        std::this_thread::sleep_for(250ms);
        send(peer, "X-Example: test");
        char byte;
        beast::error_code ec;
        peer.read_some(net::buffer(&byte, 1), ec);
        require(ec == net::error::eof && std::chrono::steady_clock::now() - start < 680ms,
                "partial-header progress restarted the deadline");
    }
    auto upload = connect(io, server);
    send(upload, header + "Content-Length: 5\r\n\r\na");
    for (int i = 0; i < 4; ++i) {
        std::this_thread::sleep_for(150ms);
        send(upload, "b");
    }
    require(response(upload, 200).body() == "abbbb", "body timeout interrupted a progressing upload");
    for (const std::string framing : {"Content-Length: 16384\r\n\r\n", "Transfer-Encoding: chunked\r\n\r\n4000\r\n"}) {
        auto peer = connect(io, server);
        send(peer, header + framing + std::string(16384, 'x'));
        response(peer, 413);
    }
    auto missing = connect(io, server);
    send(missing, "GET /missing HTTP/1.1\r\nHost: localhost\r\n\r\n");
    response(missing, 404);
}

void stop_during_rejection_drain() {
    WebServer server("127.0.0.1", 0, true);
    server.set_max_connections(0);
    server.set_io_threads(1);
    server.start();
    net::io_context io;
    auto peer = connect(io, server);
    send(peer, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n");
    auto rejected = response(peer, 503);
    require(rejected[http::field::retry_after] == "1", "socket rejection lost Retry-After");
    const auto start = std::chrono::steady_clock::now();
    server.stop(); // peer is still open in the other direction
    require(std::chrono::steady_clock::now() - start < 2s, "stop waited for the rejection drain timer");
}

// The only peer is our own ephemeral loopback server; use a bounded, synthetic response
// so this exercises transport backpressure without a model or an external endpoint.
void streaming_handoff(bool shutdown) {
    WebServer server("127.0.0.1", 0, true);
    server.set_io_threads(1);
    server.set_write_timeout(shutdown ? 20s : 400ms);
    server.set_npu_queue_length(1);
    std::promise<void> entered, proceed;
    auto gate = proceed.get_future();
    std::promise<bool> cancelled;
    server.register_handler("POST", "/v1/completions", [&](const auto& request, auto, auto stream, auto, auto token) {
        if (request.body() == "first") {
            stream("start", false);
            entered.set_value();
            gate.wait();
            stream(std::string(8 * 1024 * 1024, 'x'), !shutdown);
            cancelled.set_value(token->cancelled());
        } else {
            stream("a", false);
            std::this_thread::sleep_for(500ms);  // no outstanding write during generation
            stream("b", true);
        }
    });
    server.start();
    net::io_context io;
    const std::string post = "POST /v1/completions HTTP/1.1\r\nHost: localhost\r\nContent-Length: ";
    auto first = connect(io, server);
    send(first, post + "5\r\n\r\nfirst");
    entered.get_future().get();
    auto second = connect(io, server);
    send(second, post + "0\r\n\r\n");
    const auto until = std::chrono::steady_clock::now() + 2s;
    while (server.accelerator_status().queued == 0 && std::chrono::steady_clock::now() < until)
        std::this_thread::yield();
    bool queued = server.accelerator_status().queued == 1;
    if (!shutdown && queued) {
        auto third = connect(io, server);
        send(third, post + "0\r\n\r\n");
        auto rejected = response(third, 503);
        require(rejected[http::field::retry_after] == "1", "queue rejection lost Retry-After");
    }
    proceed.set_value();
    auto producer = cancelled.get_future();
    if (shutdown) {
        net::streambuf prefix;
        net::read_until(first, prefix, "800000\r\n"); // the large write reached the wire
        require(producer.wait_for(0s) != std::future_status::ready, "producer already finished its write");
        server.stop();
    } else {
        require(response(second, 200).body() == "ab", "queued streaming handler did not complete");
        server.stop();
    }
    require(queued && producer.get(), "producer not queued/cancelled as expected");
    require(server.get_active_connections() == 0 && !server.accelerator_status().active && server.get_active_requests() == 0,
            "socket, request or accelerator leaked after producer exit");
}

// Use the minimum worker configuration and real TCP/strands. Hold both synthetic
// producers until the client has observed status, overload and an active disconnect.
void control_during_two_turns() {
    using Target = AcceleratorRequestCoordinator::Target;
    std::atomic<bool> finish_peer{false}, owner_cancelled{false};
    WebServer server("127.0.0.1", 0, false);
    server.set_io_threads(1);
    server.set_npu_queue_length(1);
    server.set_chat_classifier([](const json& body) { return body.at("model") == "gpu" ? Target::gpu : Target::npu; });
    server.register_handler("GET", "/status", [&](const auto&, auto reply, auto, auto, auto) {
        const auto [active, queued] = server.accelerator_status();
        reply(json{{"active", active}, {"queued", queued}});
    });
    server.register_handler("POST", "/v1/chat/completions", [&](const auto&, auto reply, auto stream, auto session, auto token) {
        const auto& body = session->chat_request.body;
        if (body.at("turn") == "follower") { reply("granted"); return; }
        const bool owner = body.at("turn") == "owner";
        stream("begin", false);
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (!token->cancelled() && !finish_peer && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(2ms);
        if (owner) owner_cancelled = token->cancelled();
        if (!token->cancelled()) stream(finish_peer ? "end" : "expired", true);
    });
    server.start();
    net::io_context io;
    auto turn = [&](const char* model, const char* name) {
        auto peer = connect(io, server);
        const auto body = json{{"model", model}, {"turn", name}}.dump();
        send(peer, "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: " +
             std::to_string(body.size()) + "\r\n\r\n" + body);
        return peer;
    };
    auto status = [&] {
        auto peer = connect(io, server);
        send(peer, "GET /status HTTP/1.1\r\nHost: localhost\r\n\r\n");
        return json::parse(response(peer, 200).body());
    };
    auto npu = turn("npu", "owner");
    auto gpu = turn("gpu", "peer");
    net::streambuf npu_prefix, gpu_prefix;
    net::read_until(npu, npu_prefix, "begin\r\n");
    net::read_until(gpu, gpu_prefix, "begin\r\n");
    auto follower = turn("npu", "follower");
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (server.accelerator_status().queued == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    require(status() == json{{"active", 2}, {"queued", 1}}, "control request could not see both busy producers and their waiter");
    auto overflow = turn("npu", "follower");
    require(response(overflow, 503)[http::field::retry_after] == "1", "queue overload did not answer while both producers were busy");
    npu.set_option(tcp::socket::linger(true, 0));
    npu.close();
    require(response(follower, 200).body() == "granted" && owner_cancelled, "owner reset did not hand its device to the waiter");
    const auto drained = std::chrono::steady_clock::now() + 2s;
    while (server.accelerator_status().active == 2 && std::chrono::steady_clock::now() < drained)
        std::this_thread::yield();
    require(status() == json{{"active", 1}, {"queued", 0}}, "peer did not retain its lease");
    finish_peer = true;
    net::read_until(gpu, gpu_prefix, "3\r\nend\r\n0\r\n\r\n");
    server.stop();
    require(!server.accelerator_status().active && !server.get_active_requests() && !server.get_active_connections(), "two-worker test did not drain");
}

void route_header_isolation() {
    using Target = AcceleratorRequestCoordinator::Target;
    WebServer server("127.0.0.1", 0, true);
    server.set_io_threads(1);
    server.set_chat_classifier([](const json& body) {
        return body.value("model", "") == "gpu" ? Target::gpu : Target::npu;
    });
    std::barrier both_in(2);
    server.register_handler("POST", "/v1/chat/completions", [&](const auto&, auto reply, auto stream, auto session, auto) {
        const auto& body = session->chat_request.body;
        const std::string mode = body.value("mode", "named");
        if (mode == "routed_json") {
            session->set_route_header(body.at("rule").get<std::string>());
            if (body.value("sync", false)) both_in.arrive_and_wait();
            reply(json{{"model", body.at("model")}});
        } else if (mode == "routed_sse") {
            session->set_route_header(body.at("rule").get<std::string>());
            stream(json("data: {\"ok\":true}\n\n"), false);
            stream(json("data: [DONE]\n\n"), true);
        } else if (mode == "routed_err") {
            session->set_route_header("should-not-emit");
            reply(flm::error_model::make_error(400, "bad request", "messages"));
        } else {
            reply(json{{"model", body.value("model", "named")}});
        }
    });
    server.start();
    net::io_context io;
    auto post_chat = [&](const json& payload, const std::string& origin = "") {
        auto peer = connect(io, server);
        const std::string body = payload.dump();
        std::string req = "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n";
        if (!origin.empty()) req += "Origin: " + origin + "\r\n";
        req += "Content-Length: " + std::to_string(body.size()) + "\r\n\r\n" + body;
        send(peer, req);
        return peer;
    };

    // Concurrent routed requests with different rules must not cross-contaminate.
    auto p1 = post_chat({{"model", "npu"}, {"mode", "routed_json"}, {"rule", "warm-default"}, {"sync", true}}, "http://localhost:3000");
    auto p2 = post_chat({{"model", "gpu"}, {"mode", "routed_json"}, {"rule", "hard-largest"}, {"sync", true}}, "http://localhost:3000");
    auto r1 = response(p1, 200);
    auto r2 = response(p2, 200);
    require(r1["x-flm-route"] == "warm-default" && !r1["x-request-id"].empty(), "p1 route header wrong");
    require(r2["x-flm-route"] == "hard-largest" && !r2["x-request-id"].empty(), "p2 route header wrong");
    require(std::string(r1[http::field::access_control_expose_headers]).find("x-flm-route") != std::string::npos,
            "allowed origin did not expose x-flm-route on JSON");
    require(std::string(r1[http::field::access_control_expose_headers]).find("x-request-id") != std::string::npos,
            "allowed origin lost x-request-id exposure");

    // SSE routed success carries x-flm-route and exposes it for allowed origin.
    {
        auto peer = post_chat({{"model", "npu"}, {"mode", "routed_sse"}, {"rule", "rules-only"}}, "http://localhost:3000");
        auto reply = response(peer, 200);
        require(reply["x-flm-route"] == "rules-only", "SSE missing x-flm-route");
        require(std::string(reply[http::field::access_control_expose_headers]).find("x-flm-route") != std::string::npos,
                "allowed origin did not expose x-flm-route on SSE");
    }

    // Error and named requests must never emit x-flm-route.
    {
        auto peer = post_chat({{"model", "npu"}, {"mode", "routed_err"}}, "http://localhost:3000");
        auto reply = response(peer, 400);
        require(reply.count("x-flm-route") == 0, "error emitted x-flm-route");
        require(std::string(reply[http::field::access_control_expose_headers]).find("x-flm-route") == std::string::npos,
                "error exposed x-flm-route");
    }
    {
        auto peer = post_chat({{"model", "npu"}, {"mode", "named"}}, "http://localhost:3000");
        auto reply = response(peer, 200);
        require(reply.count("x-flm-route") == 0, "named request emitted x-flm-route");
        require(std::string(reply[http::field::access_control_expose_headers]).find("x-flm-route") == std::string::npos,
                "named request exposed x-flm-route");
    }
    server.stop();
}

// SOL-04: A slow optional d3 decision turn runs on turn_workers_ (while holding the exclusive
// decision lease) so general workers_ remain free to answer /health immediately.
void async_decision_does_not_block_control() {
    WebServer server("127.0.0.1", 0, true);
    server.set_io_threads(2);
    server.set_idle_timeout(2s);
    server.set_read_timeout(2s);
    server.set_write_timeout(2s);
    server.set_chat_classifier([](const json&) { return AcceleratorRequestCoordinator::Target::npu; });
    server.register_handler("GET", "/health", [](const auto&, auto reply, auto, auto, auto) {
        reply(json{{"status", "ok"}});
    });
    std::atomic<bool> decision_entered{false};
    std::atomic<bool> release_decision{false};
    server.set_chat_prepare([&](WebServer::ChatRequestState& chat, const std::shared_ptr<CancellationToken>& token,
                                std::function<void(std::optional<json>, bool)> done) {
        if (chat.body.value("model", "") != "auto") {
            done(std::nullopt, false);
            return false;
        }
        require(server.try_acquire_decision_turn(), "expected idle exclusive decision lease");
        AcceleratorRequestCompletionGuard acquire_guard([&] { server.release_decision_turn(); });
        auto lease_guard = std::make_shared<AcceleratorRequestCompletionGuard>(std::move(acquire_guard));
        auto done_sp = std::make_shared<decltype(done)>(std::move(done));
        const bool posted = server.post_turn_work([&chat, &decision_entered, &release_decision, token, lease_guard, done_sp] {
            if (token && token->cancelled()) {
                lease_guard->complete();
                (*done_sp)(std::nullopt, true);
                return;
            }
            decision_entered.store(true);
            while (!release_decision.load()) std::this_thread::sleep_for(5ms);
            lease_guard->complete();
            chat.body["model"] = "npu";
            chat.auto_routed = true;
            chat.routed_rule = "hard-largest";
            (*done_sp)(std::nullopt, true);
        });
        require(posted, "post_turn_work failed");
        return true;
    });
    server.register_handler("POST", "/v1/chat/completions", [](const auto&, auto reply, auto, auto session, auto) {
        if (session->chat_request.auto_routed) session->set_route_header(session->chat_request.routed_rule);
        reply(json{{"model", session->chat_request.body.at("model")}});
    });
    server.start();
    net::io_context io;
    auto chat_peer = connect(io, server);
    const std::string body = json{{"model", "auto"}}.dump();
    send(chat_peer, "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: " +
                    std::to_string(body.size()) + "\r\n\r\n" + body);
    const auto wait_start = std::chrono::steady_clock::now();
    while (!decision_entered.load()) {
        require(std::chrono::steady_clock::now() - wait_start < 2s, "async decision never started on turn_workers_");
        std::this_thread::sleep_for(2ms);
    }
    // While the decision turn is held on turn_workers_, /health must still reply immediately.
    auto health_peer = connect(io, server);
    send(health_peer, "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n");
    auto health_reply = response(health_peer, 200);
    require(health_reply.body().find("\"ok\"") != std::string::npos, "health failed during async decision");

    release_decision.store(true);
    auto chat_reply = response(chat_peer, 200);
    require(chat_reply["x-flm-route"] == "hard-largest", "async routed chat missing x-flm-route");
    server.stop();

    // After stop(), post_turn_work must return false and an owning guard must release cleanly.
    require(server.try_acquire_decision_turn(), "expected free lease after stop");
    {
        AcceleratorRequestCompletionGuard guard([&] { server.release_decision_turn(); });
        bool ran = false;
        require(!server.post_turn_work([&] { ran = true; }), "post_turn_work succeeded after stop");
        require(!ran, "post_turn_work ran task after stop");
    }
    require(server.try_acquire_decision_turn(), "lease leaked on failed post_turn_work");
    server.release_decision_turn();
}

int main() {
    try {
        WebServer server("127.0.0.1", 0, true);
        server.set_io_threads(1);
        server.set_idle_timeout(500ms);
        server.set_read_timeout(400ms);
        server.set_write_timeout(1s);
        server.start();
        net::io_context io;
        tcp::socket peer(io);
        peer.connect({net::ip::make_address("127.0.0.1"), server.listening_port()});
        send(peer, "OPTIONS / HTTP/1.1\r\nHost: localhost\r\nOrigin: http://localhost\r\nAccess-Control-Request-Headers: x-test\r\n\r\n");
        beast::flat_buffer buffer;
        http::response<http::string_body> reply;
        http::read(peer, buffer, reply);
        require(reply.result_int() == 200 && !reply.keep_alive(), "preflight must close");
        require(reply[http::field::vary] == "Origin", "preflight lost Vary: Origin");
        require(reply[http::field::access_control_allow_headers] == "x-test", "preflight lost requested headers");
        server.stop();
        request_deadlines();
        stop_during_rejection_drain();
        streaming_handoff(false);
        streaming_handoff(true);
        control_during_two_turns();
        route_header_isolation();
        async_decision_does_not_block_control();
        return 0;
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
