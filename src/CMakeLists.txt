find_package(Threads REQUIRED)
add_library(memfd_ipc STATIC
    memfd_helper.cpp
    memfd_packet.cpp
    memfd_transport.cpp
    memfd_data_plane.cpp
    memfd_client.cpp
    memfd_server.cpp
)

add_compile_options(-fsanitize=address,undefined)
add_link_options(-fsanitize=address,undefined)

target_link_libraries(memfd_ipc PRIVATE Threads::Threads)
