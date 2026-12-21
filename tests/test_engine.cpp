#include "job_engine.hpp"
#include <atomic>
#include <iostream>
#include <string>

using namespace std::chrono_literals;
using namespace reliable;

void require(bool condition, const std::string& message) {
    if (!condition) throw std::runtime_error(message);
}

template<typename Error, typename F>
void expect_throw(F fn) {
    try { fn(); } catch (const Error&) { return; }
    throw std::runtime_error("Expected exception was not thrown");
}

void concurrency() {
    JobEngine pool(4, 16);
    std::atomic<int> active{0}, peak{0};
    std::vector<std::future<int>> futures;
    for (int i = 0; i < 100; ++i) {
        futures.push_back(pool.submit([&, i] {
            auto n = ++active;
            auto old = peak.load();
            while (n > old && !peak.compare_exchange_weak(old,n)) {}
            std::this_thread::sleep_for(2ms);
            --active;
            return i;
        }));
    }
    for (int i = 0; i < 100; ++i) require(futures[i].get() == i,"Result mismatch");
    pool.shutdown();
    auto m = pool.metrics();
    require(m.succeeded == 100 && m.running == 0 && m.queued == 0,"Invalid completion counts");
    require(peak > 1 && peak <= 4,"Unexpected concurrency");
    require(m.peak_queued <= 16,"Queue limit exceeded");
}

void retries_and_failures() {
    JobEngine pool(2, 3);
    auto retry = pool.submit([attempt=0]() mutable {
        if (++attempt < 3) throw std::runtime_error("retryable");
        return 42;
    }, RetryPolicy{2,0ms});
    auto fail = pool.submit([]() -> int {throw std::runtime_error("permanent");}, RetryPolicy{1,0ms});
    require(retry.get() == 42,"Retry did not succeed");
    expect_throw<std::runtime_error>([&]{fail.get();});
    pool.shutdown();
    auto m = pool.metrics();
    require(m.retries == 3 && m.succeeded == 1 && m.failed == 1,"Invalid retry statistics");
}

void overload() {
    JobEngine pool(1, 1);
    std::promise<void> release, entered;
    auto gate = release.get_future().share();
    auto first = pool.submit([&]{entered.set_value();gate.wait();return 1;});
    entered.get_future().wait();
    auto second = pool.submit([]{return 2;});
    bool rejected = false;
    try { pool.submit([]{return 3;}, {}, 5ms); }
    catch (const QueueFull&) { rejected = true; }
    release.set_value();
    require(rejected,"Overloaded queue should reject");
    require(first.get()==1 && second.get()==2,"Accepted work lost");
    pool.shutdown();
    require(pool.metrics().rejected==1,"Invalid rejection metric");
}

void graceful_shutdown() {
    JobEngine pool(2, 8);
    std::vector<std::future<int>> futures;
    for(int i=0;i<8;++i) futures.push_back(pool.submit([i]{std::this_thread::sleep_for(1ms);return i;}));
    pool.shutdown();
    pool.shutdown();
    for(int i=0;i<8;++i) require(futures[i].get()==i,"Shutdown dropped accepted work");
    expect_throw<EngineClosed>([&]{pool.submit([]{return 0;});});
    require(pool.metrics().rejected==1,"Post-shutdown rejection missing");
}

void validation() {
    expect_throw<std::invalid_argument>([]{JobEngine invalid(0,1);});
    JobEngine pool(1,1);
    expect_throw<std::invalid_argument>([&]{pool.submit({});});
    expect_throw<std::invalid_argument>([&]{pool.submit([]{return 1;},RetryPolicy{21,0ms});});
}

void multi_producer() {
    JobEngine pool(4,8);
    std::vector<std::thread> producers;
    std::atomic<int> total{0};
    std::atomic<bool> failed{false};
    for(int i=0;i<4;++i) producers.emplace_back([&]{
        try { for(int j=0;j<40;++j) total += pool.submit([]{return 1;}, {}, 2s).get(); }
        catch (...) { failed=true; }
    });
    for(auto& producer:producers) producer.join();
    pool.shutdown();
    require(!failed && total==160 && pool.metrics().succeeded==160,"Concurrent producer failure");
}

int main() {
    std::vector<std::pair<std::string,void(*)()>> tests{
        {"concurrency",concurrency},{"retries and failures",retries_and_failures},
        {"overload",overload},{"graceful shutdown",graceful_shutdown},
        {"validation",validation},{"multiple producers",multi_producer}
    };
    int passed=0;
    for(const auto& test:tests) {
        try {test.second();++passed;std::cout<<"PASS "<<test.first<<'\n';}
        catch(const std::exception& ex){std::cerr<<"FAIL "<<test.first<<": "<<ex.what()<<'\n';}
    }
    std::cout<<passed<<"/"<<tests.size()<<" passed\n";
    return passed==static_cast<int>(tests.size())?0:1;
}
