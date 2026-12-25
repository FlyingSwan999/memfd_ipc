
add_executable(ipc_client client.cpp)
target_include_directories(ipc_client PRIVATE ${PROJECT_SOURCE_DIR}/inc)
target_link_libraries(ipc_client PRIVATE memfd_ipc -pthread)

add_executable(ipc_server server.cpp)
target_include_directories(ipc_server PRIVATE ${PROJECT_SOURCE_DIR}/inc)
target_link_libraries(ipc_server PRIVATE memfd_ipc -pthread)
