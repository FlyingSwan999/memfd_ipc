find_packages(Threads REQUIRED)
add_executable(ipc_client client.cpp)
target_link_libraries(ipc_client PRIVATE memfd_ipc Threads:;Threads)

add_executable(ipc_server server.cpp)
target_link_libraries(ipc_server PRIVATE memfd_ipc Threads:;Threads)
