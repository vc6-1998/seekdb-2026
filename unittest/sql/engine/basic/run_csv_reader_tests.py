#!/usr/bin/env python3
"""Build and run focused CSV/JSONL Google Tests using an existing Linux Release build.

The competition snapshot has no unittest/CMakeLists.txt. Reuse the production
compile/link settings without changing the build system or retaining a large
standalone test executable. Run build.sh release --make -j6 seekdb first.
"""
import argparse
import json
import os
import shlex
import subprocess
import tempfile
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build-dir', type=Path)
    parser.add_argument('--report-dir', required=True, type=Path)
    parser.add_argument('--gtest-filter', default='*')
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[4]
    build = (args.build_dir or root / 'build_release').resolve()
    reports = args.report_dir.resolve()
    reports.mkdir(parents=True, exist_ok=True)
    commands = json.loads((build / 'compile_commands.json').read_text())
    unit = next(c for c in commands if 'unity_ob_sql_ob_sql_engine_basic_' in c['file'])

    def run(command, cwd, log):
        with (reports / log).open('w') as output:
            result = subprocess.run(command, cwd=cwd, stdout=output, stderr=subprocess.STDOUT, env={**os.environ, "SEEKDB_TEST_SOURCE_ROOT":str(root)})
        if result.returncode:
            print((reports / log).read_text()[-8000:])
            raise SystemExit(result.returncode)

    with tempfile.TemporaryDirectory(prefix='seekdb-csv-unit-') as temporary:
        work = Path(temporary)
        objects = []
        for source in ['test_csv_reader.cpp', 'test_jsonl_reader.cpp', 'test_parquet_reader.cpp', 'test_file_interface.cpp', 'test_file_copy.cpp']:
            source_path = Path(__file__).with_name(source)
            if not source_path.exists():
                continue
            output = work / (source + '.o')
            compile_args = shlex.split(unit['command'])
            compile_args[compile_args.index('-o') + 1] = str(output)
            compile_args[-1] = str(source_path)
            run(compile_args, unit['directory'], source + '-compile.log')
            objects.append(str(output))
        link = shlex.split((build / 'src/observer/CMakeFiles/seekdb.dir/link.txt').read_text())
        link = [a for a in link if not a.startswith('CMakeFiles/ob_main.dir/')]
        index = link.index('-o')
        link[index + 1] = str(work / 'csv_tests')
        libraries = root / 'deps/3rd/usr/local/oceanbase/deps/devel/lib'
        link[index:index] = objects + [str(libraries / 'libgtest_main.a'), str(libraries / 'libgtest.a')]
        run(link, build / 'src/observer', 'unit-link.log')
        run([str(work / 'csv_tests'), '--gtest_output=xml:' + str(reports / 'unit-tests.xml'), '--gtest_filter=' + args.gtest_filter], work, 'unit-tests.log')
    print((reports / 'unit-tests.log').read_text())


if __name__ == '__main__':
    main()
