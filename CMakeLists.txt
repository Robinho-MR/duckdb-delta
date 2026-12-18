cmake_minimum_required(VERSION 3.5)
include(ExternalProject)

# Core config
set(TARGET_NAME delta)

set(EXTENSION_NAME ${TARGET_NAME}_extension)
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)

project(${TARGET_NAME})

include_directories(src/include)

# Delta is written against DuckDB's stable C++ API only (tools/cpp/duckdb_cpp.hpp): it includes nothing of the
# engine. The sources of the engine-internal implementation in src/ are kept for reference while the port is in
# progress, and are not built.
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(EXTENSION_SOURCES
    src/v2/delta_v2_catalog.cpp
    src/v2/delta_v2_extension.cpp
    src/v2/delta_v2_functions.cpp
    src/v2/delta_v2_kernel.cpp
    src/v2/delta_v2_scan.cpp
    src/v2/delta_v2_util.cpp
    src/v2/delta_v2_write.cpp)
set(DELTA_INCLUDE_DIRS ${CMAKE_CURRENT_LIST_DIR}/src/v2/include
                       ${DUCKDB_MODULE_BASE_DIR}/tools/cpp)

# A delta-kernel-rs built beforehand: its checkout, with the library under target/ and the patched header under
# codegen/include. Empty builds the kernel from source.
set(DELTA_KERNEL_PREBUILT_DIR
    ""
    CACHE PATH "A delta-kernel-rs checkout with a built delta_kernel_ffi")

# Custom config TODO: figure out if we really need this?
if(APPLE)
  set(PLATFORM_LIBS
      m
      c
      System
      resolv
      "-framework Corefoundation -framework SystemConfiguration -framework Security"
  )
elseif(UNIX)
  set(PLATFORM_LIBS m c resolv)
elseif(WIN32)
  set(PLATFORM_LIBS
      ntdll
      crypt32
      ncrypt
      secur32
      ws2_32
      userenv
      bcrypt
      msvcrt
      advapi32
      RuntimeObject)
else()
  message(STATUS "UNKNOWN OS")
endif()

# Setup delta-kernel-rs dependency
set(KERNEL_NAME delta_kernel)

# Set default ExternalProject root directory
set_directory_properties(PROPERTIES EP_PREFIX ${CMAKE_BINARY_DIR}/rust)

set(RUST_ENV_VARS "")

# Propagate arch to rust build for CI
set(RUST_PLATFORM_TARGET "")
if("${OS_NAME}" STREQUAL "linux")
  if("${OS_ARCH}" STREQUAL "arm64")
    set(RUST_PLATFORM_TARGET "aarch64-unknown-linux-gnu")
  else()
    set(RUST_PLATFORM_TARGET "x86_64-unknown-linux-gnu")
  endif()

  # Point Rust openssl-sys at vcpkg OpenSSL and force static linking
  set(RUST_ENV_VARS
      ${RUST_ENV_VARS}
      OPENSSL_STATIC=1
      OPENSSL_LIB_DIR=${CMAKE_BINARY_DIR}/vcpkg_installed/${VCPKG_TARGET_TRIPLET}/lib
      OPENSSL_INCLUDE_DIR=${CMAKE_BINARY_DIR}/vcpkg_installed/${VCPKG_TARGET_TRIPLET}/include
  )
elseif("${OS_NAME}" STREQUAL "osx")
  if("${OSX_BUILD_ARCH}" STREQUAL "arm64")
    set(RUST_PLATFORM_TARGET "aarch64-apple-darwin")
  elseif("${OSX_BUILD_ARCH}" STREQUAL "x86_64")
    set(RUST_PLATFORM_TARGET "x86_64-apple-darwin")
  elseif("${OS_ARCH}" STREQUAL "arm64")
    set(RUST_PLATFORM_TARGET "aarch64-apple-darwin")
  endif()
elseif(WIN32)
  if(MINGW AND "${OS_ARCH}" STREQUAL "arm64")
    set(RUST_PLATFORM_TARGET "aarch64-pc-windows-gnu")
  elseif(MINGW AND "${OS_ARCH}" STREQUAL "amd64")
    set(RUST_PLATFORM_TARGET "x86_64-pc-windows-gnu")
  elseif(MSVC AND "${OS_ARCH}" STREQUAL "arm64")
    set(RUST_PLATFORM_TARGET "aarch64-pc-windows-msvc")
  elseif(MSVC AND "${OS_ARCH}" STREQUAL "amd64")
    set(RUST_PLATFORM_TARGET "x86_64-pc-windows-msvc")
  endif()
endif()

# We currently only support the predefined targets.
if("${RUST_PLATFORM_TARGET}" STREQUAL "")
  message(FATAL_ERROR "Failed to detect the correct platform")
endif()

set(RUST_PLATFORM_PARAM "--target=${RUST_PLATFORM_TARGET}")
message(STATUS "Building for rust target: ${RUST_PLATFORM_TARGET}")

# Remove whitespaces before and after to prevent messed up env variables
string(STRIP "${RUST_ENV_VARS}" RUST_ENV_VARS)

# Define all the relevant delta-kernel-rs paths/names
if(NOT "${DELTA_KERNEL_PREBUILT_DIR}" STREQUAL "")
  set(DELTA_KERNEL_LIBPATH
      "${DELTA_KERNEL_PREBUILT_DIR}/target/${RUST_PLATFORM_TARGET}/release/${CMAKE_STATIC_LIBRARY_PREFIX}delta_kernel_ffi${CMAKE_STATIC_LIBRARY_SUFFIX}"
  )
  set(DELTA_KERNEL_INCLUDE_DIR "${DELTA_KERNEL_PREBUILT_DIR}/codegen/include")
  add_custom_target(${KERNEL_NAME})
else()
  set(DELTA_KERNEL_INCLUDE_DIR "${CMAKE_BINARY_DIR}/codegen/include")
set(DELTA_KERNEL_LIBNAME
    "${CMAKE_STATIC_LIBRARY_PREFIX}delta_kernel_ffi${CMAKE_STATIC_LIBRARY_SUFFIX}"
)
set(DELTA_KERNEL_LIBPATH
    "${CMAKE_BINARY_DIR}/rust/src/delta_kernel/target/${RUST_PLATFORM_TARGET}/$<IF:$<CONFIG:Debug>,debug,release>/${DELTA_KERNEL_LIBNAME}"
)
set(DELTA_KERNEL_FFI_HEADER_PATH
    "${CMAKE_BINARY_DIR}/rust/src/delta_kernel/target/ffi-headers")
set(DELTA_KERNEL_FFI_HEADER_C
    "${CMAKE_BINARY_DIR}/rust/src/delta_kernel/target/ffi-headers/delta_kernel_ffi.h"
)
set(DELTA_KERNEL_FFI_HEADER_CXX
    "${CMAKE_BINARY_DIR}/rust/src/delta_kernel/target/ffi-headers/delta_kernel_ffi.hpp"
)

set(DELTA_KERNEL_FFI_HEADER_PATCHED
    "${CMAKE_BINARY_DIR}/codegen/include/generated_delta_kernel_ffi.hpp")

# Cargo optimization/debug symbol flags
set(CARGO_PROFILE "$<IF:$<CONFIG:Debug>,dev,release>")

# Add rust_example as a CMake target
ExternalProject_Add(
  ${KERNEL_NAME}
  GIT_REPOSITORY "https://github.com/delta-io/delta-kernel-rs"
  GIT_TAG v0.30.1
  # Prints the env variables passed to the cargo build to the terminal, useful
  # in debugging because passing them through CMake is an error-prone mess
  CONFIGURE_COMMAND ${CMAKE_COMMAND} -E env ${RUST_UNSET_ENV_VARS}
                    ${RUST_ENV_VARS} env
  UPDATE_COMMAND ""
  BUILD_IN_SOURCE 1
  # Build debug build
  BUILD_COMMAND
    ${CMAKE_COMMAND} -E env ${RUST_UNSET_ENV_VARS} ${RUST_ENV_VARS} cargo build
    --package delta_kernel_ffi --profile=${CARGO_PROFILE} --features
    "default-engine-rustls,arrow,test-ffi,delta-kernel-unity-catalog,tracing"
    ${RUST_PLATFORM_PARAM}
  # acceptance depends on delta_kernel_benchmarks (regular dep, not dev), whose
  # build.rs downloads benchmark workload data we don't need. Pre-create the
  # .done marker to skip it.
  COMMAND ${CMAKE_COMMAND} -E make_directory
          "${CMAKE_BINARY_DIR}/rust/src/delta_kernel/benchmarks/workloads"
  COMMAND ${CMAKE_COMMAND} -E touch
          "${CMAKE_BINARY_DIR}/rust/src/delta_kernel/benchmarks/workloads/.done"
  # Build DATs
  COMMAND
    ${CMAKE_COMMAND} -E env ${RUST_UNSET_ENV_VARS} ${RUST_ENV_VARS} cargo build
    --manifest-path=${CMAKE_BINARY_DIR}/rust/src/delta_kernel/acceptance/Cargo.toml
  # Copy, patch, and generate the C++ FFI header into codegen/include/. See
  # scripts/ffi/generate_delta_kernel_ffi_header and cbindgen#402 for details.
  COMMAND
    sh ${CMAKE_CURRENT_SOURCE_DIR}/scripts/ffi/generate_delta_kernel_ffi_header
    ${CMAKE_CURRENT_SOURCE_DIR}/scripts/ffi ${DELTA_KERNEL_FFI_HEADER_CXX}
    ${CMAKE_BINARY_DIR}/codegen/include
  # Define the byproducts, required for building with Ninja
  BUILD_BYPRODUCTS "${DELTA_KERNEL_LIBPATH}"
  BUILD_BYPRODUCTS "${DELTA_KERNEL_FFI_HEADER_C}"
  BUILD_BYPRODUCTS "${DELTA_KERNEL_FFI_HEADER_CXX}"
  INSTALL_COMMAND ""
  LOG_BUILD ON
  LOG_CONFIGURE ON
  LOG_MERGED_STDOUTERR ON
  LOG_OUTPUT_ON_FAILURE ON)

endif()

build_static_extension_capi_unstable(${TARGET_NAME} "" ${EXTENSION_SOURCES})
target_include_directories(${EXTENSION_NAME} PRIVATE ${DELTA_INCLUDE_DIRS})
target_link_libraries(${EXTENSION_NAME} duckdb_cpp_api)
if(EMSCRIPTEN OR WASM_LOADABLE_EXTENSIONS)
  build_loadable_extension_capi_unstable(
    ${TARGET_NAME} "" ${EXTENSION_SOURCES}
    ${DUCKDB_MODULE_BASE_DIR}/tools/cpp/duckdb_cpp.cpp)
else()
  build_loadable_extension_capi_unstable(${TARGET_NAME} "" ${EXTENSION_SOURCES})
  target_link_libraries(${LOADABLE_EXTENSION_NAME} duckdb_cpp_api_loadable)
endif()
target_compile_definitions(${LOADABLE_EXTENSION_NAME} PRIVATE DUCKDB_CPP_API_LOADABLE)
target_include_directories(${LOADABLE_EXTENSION_NAME} PRIVATE ${DELTA_INCLUDE_DIRS})

include_directories("${DELTA_KERNEL_INCLUDE_DIR}")

# The generated FFI header is copied to codegen/include/ and patched at build
# time (see scripts/ffi/{prefix,suffix}.inc; inline_msvc_compat.inc is generated
# dynamically). TODO: when cbindgen C-linkage issue is resolved upstream, remove
# the sed patches.

# Hides annoying linker warnings
set(CMAKE_OSX_DEPLOYMENT_TARGET
    13.3
    CACHE STRING "Minimum OS X deployment version" FORCE)

# Add the default client
add_compile_definitions(DEFINE_DEFAULT_ENGINE DEFINE_DEFAULT_ENGINE_BASE)

# Link delta-kernal-rs to static lib
target_link_libraries(${EXTENSION_NAME} ${DELTA_KERNEL_LIBPATH}
                      ${PLATFORM_LIBS})
add_dependencies(${EXTENSION_NAME} delta_kernel)

# Link delta-kernal-rs to dynamic lib
target_link_libraries(${LOADABLE_EXTENSION_NAME} ${DELTA_KERNEL_LIBPATH}
                      ${PLATFORM_LIBS})
add_dependencies(${LOADABLE_EXTENSION_NAME} delta_kernel)

# The kernel's object store client links OpenSSL
find_package(OpenSSL QUIET)
if(OPENSSL_FOUND)
  target_link_libraries(${EXTENSION_NAME} OpenSSL::SSL OpenSSL::Crypto)
  target_link_libraries(${LOADABLE_EXTENSION_NAME} OpenSSL::SSL OpenSSL::Crypto)
endif()

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
