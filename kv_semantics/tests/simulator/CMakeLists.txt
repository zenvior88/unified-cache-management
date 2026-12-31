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
add_library(kv_io_stub STATIC
    src/detail/IoWire.cc
    src/detail/IoStore.cc
    src/detail/IoData.cc
    src/detail/MemoryIoBackend.cc)
target_include_directories(kv_io_stub PUBLIC include)
add_library(kv_socket_frame STATIC src/detail/SocketFrame.cc)
target_include_directories(kv_socket_frame PUBLIC include)
add_library(kv_io_control STATIC src/detail/WorkerControl.cc)
target_include_directories(kv_io_control PUBLIC include)
target_link_libraries(kv_io_control PUBLIC kv_io_stub nlohmann_json::nlohmann_json)
add_library(kv_cluster_simulator STATIC src/KVCluster.cc src/KVNode.cc src/KVDataPlane.cc src/KVNetworkFault.cc src/CephAdminAdapter.cc)
target_include_directories(kv_cluster_simulator PUBLIC include)
target_link_libraries(kv_cluster_simulator PRIVATE kv_process kv_io_control)
add_dependencies(kv_cluster_simulator kv-osd-agent-worker)

# Only the optional CPU RoCE peer needs the new client's wire handshake.
set(KV_ROCE_CLIENT_ROOT "" CACHE PATH "KVClient source tree (kv_semantics)")
option(KV_DATAPLANE_STUB "Build the data-plane stub core and its unit tests" OFF)
if(KV_DATAPLANE_STUB OR KV_ROCE_CLIENT_ROOT)
    add_executable(kv-dataplane-worker src/KVDataPlaneWorker.cc src/transport/SocketServer.cc)
    target_link_libraries(kv-dataplane-worker PRIVATE kv_io_control kv_process kv_socket_frame Threads::Threads)
endif()
if(KV_ROCE_CLIENT_ROOT)
    target_compile_definitions(kv_cluster_simulator PRIVATE KV_HAS_ROCE=1)
    target_compile_definitions(kv-dataplane-worker PRIVATE KV_HAS_ROCE=1)
    find_library(IBVERBS_LIBRARY ibverbs REQUIRED)
    set(roce_src "${KV_ROCE_CLIENT_ROOT}/src/provider/cpu_roce")
    target_sources(kv-dataplane-worker PRIVATE src/transport/RoceServer.cc
        ${roce_src}/roce_wire.cc ${roce_src}/roce_tcp_channel.cc)
    target_include_directories(kv-dataplane-worker PRIVATE
        ${KV_ROCE_CLIENT_ROOT}/include ${KV_ROCE_CLIENT_ROOT}/src ${KV_ROCE_CLIENT_ROOT}/src/common)
    target_link_libraries(kv-dataplane-worker PRIVATE ${IBVERBS_LIBRARY})
endif()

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

    option(KV_DATAPLANE_ADAPTER "Build the provider adapter and the data-plane smoke test" OFF)
    set(KV_DATAPLANE_KV_CLIENT_LIB "" CACHE FILEPATH
        "Prebuilt libkv_client for the data-plane smoke test")
    set(KV_SEMANTICS_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/../..")

    # What a translation unit needs to compile against the production client and
    # the simulator IO layer: the include directories, without the prebuilt
    # client library. The adapter and the compile check of the data-plane agent
    # test both take them from here, so the list exists once.
    add_library(kv_dataplane_headers INTERFACE)
    target_include_directories(kv_dataplane_headers INTERFACE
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
    if(KV_DATAPLANE_STUB)
        # One io test target: what it is built from, what it links, what has to
        # exist before it, and the ctest labels and timeout it runs with.
        function(add_io_test target)
            cmake_parse_arguments(ARG "" "LABELS;TIMEOUT"
                "SOURCES;LINK;DEPENDS;INCLUDES;DEFINITIONS" ${ARGN})
            if(ARG_UNPARSED_ARGUMENTS)
                message(FATAL_ERROR
                    "add_io_test(${target}): unknown arguments ${ARG_UNPARSED_ARGUMENTS}")
            endif()
            add_executable(${target} ${ARG_SOURCES})
            if(ARG_INCLUDES)
                target_include_directories(${target} PRIVATE ${ARG_INCLUDES})
            endif()
            target_link_libraries(${target} PRIVATE ${ARG_LINK})
            if(ARG_DEFINITIONS)
                target_compile_definitions(${target} PRIVATE ${ARG_DEFINITIONS})
            endif()
            if(ARG_DEPENDS)
                add_dependencies(${target} ${ARG_DEPENDS})
            endif()
            add_test(NAME ${target} COMMAND ${target})
            set_tests_properties(${target} PROPERTIES
                LABELS "${ARG_LABELS}" TIMEOUT ${ARG_TIMEOUT})
        endfunction()

        add_io_test(io_stub_tests
            SOURCES tests/io_wire_test.cc tests/io_backend_test.cc tests/io_file_store_test.cc
            LINK kv_io_stub kv_socket_frame GTest::Main
            LABELS io-stub TIMEOUT 60)

        # Contract test: the only place where the test-side codec and the
        # production protocol implementation meet.
        add_io_test(io_contract_tests
            SOURCES tests/io_contract_test.cc
                ${KV_SEMANTICS_ROOT}/src/trans/proto/kv_protocol.cc
                ${KV_SEMANTICS_ROOT}/src/client/key_resolver.cc
            INCLUDES include
                ${KV_SEMANTICS_ROOT}/include
                ${KV_SEMANTICS_ROOT}/src/trans
                ${KV_SEMANTICS_ROOT}/src/trans/proto
                ${KV_SEMANTICS_ROOT}/src/client
                ${KV_SEMANTICS_ROOT}/src/common/third_party/xxhash
            LINK kv_io_stub GTest::Main
            LABELS io-stub TIMEOUT 60)

        # Node process: the worker executable and the process-level test that
        # starts it and talks to both channels. They live outside the core,
        # because they need POSIX sockets and JSON.

        # The data plane as an execution body of a node: the node identity it
        # shares, its own lifecycle, and the two failure levels.
        add_io_test(io_node_dataplane_tests
            SOURCES tests/io_node_dataplane_test.cc
            LINK kv_io_stub kv_socket_frame kv_cluster_simulator kv_process GTest::Main
            DEFINITIONS SIMULATOR_FAKE_AGENT_LIB="$<TARGET_FILE:simulator_fake_agent>"
            DEPENDS kv-dataplane-worker simulator_fake_agent
            LABELS io-stub TIMEOUT 120)

        if(KV_ROCE_CLIENT_ROOT AND KV_DATAPLANE_KV_CLIENT_LIB)
            add_executable(kv-roce-io-client tests/roce_io_client.cc)
            target_include_directories(kv-roce-io-client PRIVATE ${KV_ROCE_CLIENT_ROOT}/include)
            target_link_libraries(kv-roce-io-client PRIVATE "${KV_DATAPLANE_KV_CLIENT_LIB}")
            add_agent_test(node_transport_test tests/node_transport_test.cc)
            target_link_libraries(node_transport_test PRIVATE kv_socket_frame kv_io_stub)
            add_dependencies(node_transport_test kv-roce-io-client kv-dataplane-worker simulator_fake_agent)
            target_compile_definitions(node_transport_test PRIVATE SIMULATOR_FAKE_AGENT_LIB="$<TARGET_FILE:simulator_fake_agent>")
        endif()

        add_library(io_provider STATIC
            adapter/StubTransProvider.cc
            adapter/SocketTransProvider.cc)
        target_link_libraries(io_provider PUBLIC kv_dataplane_headers kv_io_stub kv_socket_frame)

        # Optional end-to-end checks through the production client.
        if(KV_DATAPLANE_ADAPTER AND KV_DATAPLANE_KV_CLIENT_LIB)
            add_library(io_adapter STATIC tests/client_io.cc)
            target_link_libraries(io_adapter PUBLIC io_provider kv_dataplane_headers
                "${KV_DATAPLANE_KV_CLIENT_LIB}")
            add_io_test(io_namespace_tests
                SOURCES tests/io_namespace_test.cc
                LINK io_adapter GTest::Main
                LABELS io-dataplane TIMEOUT 120)

            # The namespace over the data-plane process of every serving node:
            # the same subject, with the node boundary in the way.
            add_io_test(io_namespace_process_tests
                SOURCES tests/io_namespace_process_test.cc
                LINK io_adapter kv_cluster_simulator kv_process GTest::Main
                DEFINITIONS SIMULATOR_FAKE_AGENT_LIB="$<TARGET_FILE:simulator_fake_agent>"
                DEPENDS kv-dataplane-worker simulator_fake_agent
                LABELS io-dataplane TIMEOUT 180)
        endif()
    endif()

    set(KV_AGENT_LIBRARY "" CACHE FILEPATH "Agent library for real MON tests")
    if(KV_AGENT_LIBRARY)
        include(GoogleTest)
        set(sources
            ../agent/agent_control_plane_test.cc
            ../agent/agent_scale_test.cc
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
            elseif(case MATCHES "^AgentScaleTest[.]")
                set(labels "scale;slow")
            else()
                message(FATAL_ERROR "Unclassified Agent test: ${case}")
            endif()
            set_tests_properties("${case}" PROPERTIES
                ENVIRONMENT "KV_AGENT_LIBRARY=${KV_AGENT_LIBRARY}"
                LABELS "agent;${labels}" RESOURCE_LOCK kv_mon TIMEOUT 300
                FAIL_REGULAR_EXPRESSION "Running 0 tests")
            if(case STREQUAL "AgentRecoveryTest.AutoOutAndRejoin")
                set_tests_properties("${case}" PROPERTIES TIMEOUT 1220)
            elseif(case MATCHES "^AgentScaleTest[.]")
                set_tests_properties("${case}" PROPERTIES TIMEOUT 1320)
            endif()
            if(case MATCHES "^AgentConcurrencyTest[.]")
                # KV_CASE_REPEATS reruns the case on a fresh MON per iteration.
                # The launcher bounds each iteration, so keep this limit above it.
                set_tests_properties("${case}" PROPERTIES TIMEOUT 3600)
            endif()
        endforeach()
    endif()
endif()
