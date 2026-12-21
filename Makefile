CXX ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -Wpedantic -pthread
CPPFLAGS += -Iinclude
.PHONY: all test benchmark clean
all: build/reliable-jobs
build:
	mkdir -p build
build/reliable-jobs: src/main.cpp include/job_engine.hpp | build
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) src/main.cpp -o $@
build/test_engine: tests/test_engine.cpp include/job_engine.hpp | build
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) tests/test_engine.cpp -o $@
test: build/test_engine
	./build/test_engine
benchmark: build/reliable-jobs
	./build/reliable-jobs 1000 1
	./build/reliable-jobs 1000 4
clean:
	rm -rf build
