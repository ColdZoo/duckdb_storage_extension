cmake_minimum_required(VERSION 2.8.12...3.29)

project(MinimalCsvExtension)

include_directories(include)

build_static_extension(minimal_csv minimal_csv_extension.cpp)
set(PARAMETERS "-warnings")
build_loadable_extension(minimal_csv ${PARAMETERS} minimal_csv_extension.cpp)

install(
  TARGETS minimal_csv_extension
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
