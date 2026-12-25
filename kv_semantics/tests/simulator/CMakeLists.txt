# MIT License
#
# Copyright (c) 2026 Huawei Technologies Co., Ltd. All rights reserved.
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

cmake_minimum_required(VERSION 3.16)
project(KVClusterSimulator LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")
find_package(Threads REQUIRED)
find_package(nlohmann_json REQUIRED)

add_library(kv_process STATIC src/Process.cc)
target_include_directories(kv_process PUBLIC include)
target_link_libraries(kv_process PUBLIC nlohmann_json::nlohmann_json Threads::Threads)

function(add_agent_process target source)
    add_executable(${target} ${source})
    target_include_directories(${target} PRIVATE ../../agent/include include)
    target_link_libraries(${target} PRIVATE kv_process ${CMAKE_DL_LIBS})
endfunction()

add_agent_process(kv-osd-agent-worker src/OSDAgentWorker.cc)
add_library(kv_cluster_simulator STATIC src/KVCluster.cc src/KVNode.cc src/KVDataPlane.cc src/KVNetworkFault.cc src/CephAdminAdapter.cc)
target_include_directories(kv_cluster_simulator PUBLIC include)
target_link_libraries(kv_cluster_simulator PRIVATE kv_process)
add_dependencies(kv_cluster_simulator kv-osd-agent-worker)

include(CTest)
if(BUILD_TESTING)
    find_package(GTest REQUIRED)
    add_agent_process(kv-client-agent-worker src/ClientAgentWorker.cc)
    function(add_agent_test target)
        add_executable(${target} ${ARGN})
        target_include_directories(${target} PRIVATE include ../agent)
        target_link_libraries(${target} PRIVATE GTest::Main kv_cluster_simulator kv_process)
        add_dependencies(${target} kv-client-agent-worker)
    endfunction()

    add_library(simulator_fake_agent SHARED ../fake_agent/simulator_fake_agent.cc)
    target_include_directories(simulator_fake_agent PRIVATE ../../agent/include)
    add_agent_test(kv_cluster_simulator_test tests/kv_cluster_simulator_test.cc)
    target_compile_definitions(kv_cluster_simulator_test PRIVATE SIMULATOR_FAKE_AGENT_LIB="$<TARGET_FILE:simulator_fake_agent>")
    add_dependencies(kv_cluster_simulator_test simulator_fake_agent)
    add_test(NAME kv_cluster_simulator_test COMMAND kv_cluster_simulator_test)

    set_tests_properties(kv_cluster_simulator_test PROPERTIES LABELS unit TIMEOUT 60)

    option(KV_DATAPLANE_STUB "Build the data-plane stub core and its unit tests" OFF)
    option(KV_DATAPLANE_ADAPTER "Build the provider adapter and the data-plane smoke test" OFF)
    set(KV_DATAPLANE_KV_CLIENT_LIB "" CACHE FILEPATH
        "Prebuilt libkv_client for the data-plane smoke test")
    set(KV_SEMANTICS_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/../..")
    if(KV_DATAPLANE_STUB)
        # Self-contained: the core depends on the standard library only, so it
        # builds without the Agent library and without a Ceph image.
        add_library(kv_io_stub STATIC
            src/detail/IoWire.cc
            src/detail/IoStore.cc
            src/detail/IoData.cc
            src/detail/MemoryIoBackend.cc)
        target_include_directories(kv_io_stub PUBLIC include)
        add_executable(io_stub_tests tests/io_wire_test.cc tests/io_backend_test.cc
            tests/io_frame_test.cc)
        target_link_libraries(io_stub_tests PRIVATE kv_io_stub GTest::Main)
        add_test(NAME io_stub_tests COMMAND io_stub_tests)
        set_tests_properties(io_stub_tests PROPERTIES LABELS "io-stub" TIMEOUT 60)

        # Contract test: the only place where the test-side codec and the
        # production protocol implementation meet.
        add_executable(io_contract_tests
            tests/io_contract_test.cc
            ${KV_SEMANTICS_ROOT}/src/trans/proto/kv_protocol.cc
            ${KV_SEMANTICS_ROOT}/src/client/key_resolver.cc)
        target_include_directories(io_contract_tests PRIVATE
            include
            ${KV_SEMANTICS_ROOT}/include
            ${KV_SEMANTICS_ROOT}/src/trans
            ${KV_SEMANTICS_ROOT}/src/trans/proto
            ${KV_SEMANTICS_ROOT}/src/client
            ${KV_SEMANTICS_ROOT}/src/common/third_party/xxhash)
        target_link_libraries(io_contract_tests PRIVATE kv_io_stub GTest::Main)
        add_test(NAME io_contract_tests COMMAND io_contract_tests)
        set_tests_properties(io_contract_tests PROPERTIES LABELS "io-stub" TIMEOUT 60)

        # Node process: the worker executable and the process-level test that
        # starts it and talks to both channels. They live outside the core,
        # because they need POSIX sockets and JSON.
        add_executable(kv-memory-io-backend-worker src/MemoryIoBackendWorker.cc)
        target_link_libraries(kv-memory-io-backend-worker PRIVATE kv_io_stub kv_process)
        add_executable(io_node_process_tests tests/io_node_process_test.cc)
        target_link_libraries(io_node_process_tests PRIVATE kv_io_stub kv_process GTest::Main)
        add_dependencies(io_node_process_tests kv-memory-io-backend-worker)
        add_test(NAME io_node_process_tests COMMAND io_node_process_tests)
        set_tests_properties(io_node_process_tests PROPERTIES LABELS "io-stub" TIMEOUT 120)

        # The data plane as an execution body of a node: the node identity it
        # shares, its own lifecycle, and the two failure levels.
        add_executable(io_node_dataplane_tests tests/io_node_dataplane_test.cc)
        target_link_libraries(io_node_dataplane_tests PRIVATE
            kv_io_stub kv_cluster_simulator kv_process GTest::Main)
        target_compile_definitions(io_node_dataplane_tests PRIVATE
            SIMULATOR_FAKE_AGENT_LIB="$<TARGET_FILE:simulator_fake_agent>")
        add_dependencies(io_node_dataplane_tests
            kv-memory-io-backend-worker simulator_fake_agent)
        add_test(NAME io_node_dataplane_tests COMMAND io_node_dataplane_tests)
        set_tests_properties(io_node_dataplane_tests PROPERTIES LABELS "io-stub" TIMEOUT 120)

        # The socket transport of the provider interface, driven by hand: it
        # needs the production provider headers, not the client library.
        add_executable(io_socket_transport_tests
            tests/io_socket_transport_test.cc
            adapter/SocketTransProvider.cc)
        target_include_directories(io_socket_transport_tests PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}
            ${KV_SEMANTICS_ROOT}/include
            ${KV_SEMANTICS_ROOT}/src/trans
            ${KV_SEMANTICS_ROOT}/src/trans_provider
            ${KV_SEMANTICS_ROOT}/src/client
            ${KV_SEMANTICS_ROOT}/src/common/third_party/xxhash)
        target_link_libraries(io_socket_transport_tests PRIVATE kv_io_stub kv_process GTest::Main)
        add_dependencies(io_socket_transport_tests kv-memory-io-backend-worker)
        add_test(NAME io_socket_transport_tests COMMAND io_socket_transport_tests)
        set_tests_properties(io_socket_transport_tests PROPERTIES LABELS "io-stub" TIMEOUT 120)

        # Many client connections against one node process at the same time, with
        # a larger amount of IO.
        add_executable(io_node_concurrency_tests tests/io_node_concurrency_test.cc)
        target_link_libraries(io_node_concurrency_tests PRIVATE kv_io_stub kv_process GTest::Main)
        add_dependencies(io_node_concurrency_tests kv-memory-io-backend-worker)
        add_test(NAME io_node_concurrency_tests COMMAND io_node_concurrency_tests)
        set_tests_properties(io_node_concurrency_tests PROPERTIES LABELS "io-stub" TIMEOUT 300)

        # Adapter and smoke test: the only data-plane code that binds the
        # production client and provider types.
        if(KV_DATAPLANE_ADAPTER AND KV_DATAPLANE_KV_CLIENT_LIB)
            add_library(io_adapter STATIC
                adapter/StubTransProvider.cc
                adapter/SocketTransProvider.cc
                src/KVNamespace.cc)
            target_include_directories(io_adapter PUBLIC
                include
                ${CMAKE_CURRENT_SOURCE_DIR}
                ${KV_SEMANTICS_ROOT}/include
                ${KV_SEMANTICS_ROOT}/metrics/include
                ${KV_SEMANTICS_ROOT}/src
                ${KV_SEMANTICS_ROOT}/src/client
                ${KV_SEMANTICS_ROOT}/src/client/task
                ${KV_SEMANTICS_ROOT}/src/client/utils
                ${KV_SEMANTICS_ROOT}/src/client/view
                ${KV_SEMANTICS_ROOT}/src/common
                ${KV_SEMANTICS_ROOT}/src/common/ds
                ${KV_SEMANTICS_ROOT}/src/common/logger
                ${KV_SEMANTICS_ROOT}/src/common/runtime
                ${KV_SEMANTICS_ROOT}/src/common/utils
                ${KV_SEMANTICS_ROOT}/src/trans
                ${KV_SEMANTICS_ROOT}/src/trans/utils
                ${KV_SEMANTICS_ROOT}/src/trans_provider)
            target_link_libraries(io_adapter PUBLIC kv_io_stub
                "${KV_DATAPLANE_KV_CLIENT_LIB}")
            add_executable(io_dataplane_smoke_test tests/io_dataplane_smoke_test.cc)
            target_link_libraries(io_dataplane_smoke_test PRIVATE io_adapter GTest::Main)
            add_test(NAME io_dataplane_smoke_test COMMAND io_dataplane_smoke_test)
            set_tests_properties(io_dataplane_smoke_test PROPERTIES
                LABELS "io-dataplane" TIMEOUT 120)

            add_executable(io_namespace_tests tests/io_namespace_test.cc)
            target_link_libraries(io_namespace_tests PRIVATE io_adapter GTest::Main)
            add_test(NAME io_namespace_tests COMMAND io_namespace_tests)
            set_tests_properties(io_namespace_tests PROPERTIES
                LABELS "io-dataplane" TIMEOUT 120)

            add_executable(io_routing_tests tests/io_routing_test.cc)
            target_link_libraries(io_routing_tests PRIVATE io_adapter GTest::Main)
            add_test(NAME io_routing_tests COMMAND io_routing_tests)
            set_tests_properties(io_routing_tests PROPERTIES
                LABELS "io-dataplane" TIMEOUT 180)

            # Concurrent IO through the namespace, with a larger amount of it.
            add_executable(io_concurrency_tests tests/io_concurrency_test.cc)
            target_link_libraries(io_concurrency_tests PRIVATE io_adapter GTest::Main)
            add_test(NAME io_concurrency_tests COMMAND io_concurrency_tests)
            set_tests_properties(io_concurrency_tests PROPERTIES
                LABELS "io-dataplane" TIMEOUT 300)

            # The namespace over the data-plane process of every serving node:
            # the same subject, with the node boundary in the way.
            add_executable(io_namespace_process_tests tests/io_namespace_process_test.cc)
            target_link_libraries(io_namespace_process_tests PRIVATE
                io_adapter kv_cluster_simulator kv_process GTest::Main)
            target_compile_definitions(io_namespace_process_tests PRIVATE
                SIMULATOR_FAKE_AGENT_LIB="$<TARGET_FILE:simulator_fake_agent>")
            add_dependencies(io_namespace_process_tests
                kv-memory-io-backend-worker simulator_fake_agent)
            add_test(NAME io_namespace_process_tests COMMAND io_namespace_process_tests)
            set_tests_properties(io_namespace_process_tests PROPERTIES
                LABELS "io-dataplane" TIMEOUT 180)
        endif()
    endif()

    set(KV_AGENT_LIBRARY "" CACHE FILEPATH "Agent library for real MON tests")
    if(KV_AGENT_LIBRARY)
        include(GoogleTest)
        set(sources
            ../agent/agent_control_plane_test.cc
            ../agent/agent_concurrency_test.cc)
        set(launcher "${CMAKE_CURRENT_SOURCE_DIR}/../../scripts/ceph/run-kv-agent-cases.sh")
        add_agent_test(agent_control_plane_test ${sources})

        # Management plus IO: needs both the real Agent library and the data-plane
        # adapter, so it stays opt-in.
        if(KV_DATAPLANE_STUB AND KV_DATAPLANE_ADAPTER AND KV_DATAPLANE_KV_CLIENT_LIB)
            add_agent_test(agent_dataplane_test ../agent/agent_dataplane_test.cc)
            target_link_libraries(agent_dataplane_test PRIVATE io_adapter)
            gtest_add_tests(TARGET "${launcher}" SOURCES ../agent/agent_dataplane_test.cc
                EXTRA_ARGS "$<TARGET_FILE:agent_dataplane_test>" TEST_LIST dataplane_cases)
            set_tests_properties(${dataplane_cases} PROPERTIES
                ENVIRONMENT "KV_AGENT_LIBRARY=${KV_AGENT_LIBRARY}"
                LABELS "agent;dataplane;slow" RESOURCE_LOCK kv_mon TIMEOUT 900
                FAIL_REGULAR_EXPRESSION "Running 0 tests")
        endif()

        # CTest invokes the launcher with one exact GTest filter and one fresh MON.
        gtest_add_tests(TARGET "${launcher}" SOURCES ${sources}
            EXTRA_ARGS "$<TARGET_FILE:agent_control_plane_test>" TEST_LIST cases)
        foreach(case IN LISTS cases)
            if(case MATCHES "^AgentControlPlaneTest[.]")
                set(labels functional)
            elseif(case MATCHES "^AgentRecoveryTest[.]")
                set(labels "recovery;slow")
            elseif(case MATCHES "^AgentNetworkTest[.]")
                set(labels "network;slow")
            elseif(case MATCHES "^AgentConcurrencyTest[.]")
                set(labels "concurrency;slow")
            else()
                message(FATAL_ERROR "Unclassified Agent test: ${case}")
            endif()
            set_tests_properties("${case}" PROPERTIES
                ENVIRONMENT "KV_AGENT_LIBRARY=${KV_AGENT_LIBRARY}"
                LABELS "agent;${labels}" RESOURCE_LOCK kv_mon TIMEOUT 300
                FAIL_REGULAR_EXPRESSION "Running 0 tests")
            if(case STREQUAL "AgentRecoveryTest.AutoOutAndRejoin")
                set_tests_properties("${case}" PROPERTIES TIMEOUT 1220)
            endif()
            if(case MATCHES "^AgentConcurrencyTest[.]")
                # KV_CASE_REPEATS reruns the case on a fresh MON per iteration.
                # The launcher bounds each iteration, so keep this limit above it.
                set_tests_properties("${case}" PROPERTIES TIMEOUT 3600)
            endif()
        endforeach()
    endif()
endif()
