#!/usr/bin/env python3
"""Reproduce small independent-reader fixtures with test-only pyarrow==21.0.0."""
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

def generate(directory):
    directory.mkdir(parents=True,exist_ok=True)
    table=pa.Table.from_arrays([
        pa.array(range(17),type=pa.int32()),
        pa.array([None if i%3==0 else -i*10000000000 for i in range(17)],type=pa.int64()),
        pa.array([None if i%5==0 else i%2==0 for i in range(17)],type=pa.bool_()),
        pa.array([None if i%4==0 else i+0.25 for i in range(17)],type=pa.float64()),
        pa.array([None if i%6==0 else ['hello','中文',''][i%3] for i in range(17)],type=pa.string()),
    ],schema=pa.schema([pa.field('id',pa.int32(),nullable=False),pa.field('large',pa.int64()),pa.field('flag',pa.bool_()),pa.field('score',pa.float64()),pa.field('text',pa.string())]))
    for version in ['1.0','2.0']:
        for dictionary in [False,True]:
            for compression in ['NONE','SNAPPY']:
                name=f"v{version[0]}-{'dict' if dictionary else 'plain'}-{compression.lower()}.parquet"
                pq.write_table(table,directory/name,row_group_size=7,use_dictionary=dictionary,
                    compression=compression,data_page_version=version,write_page_checksum=True)
    pq.write_table(table.slice(0,0),directory/'empty.parquet',compression='NONE')
    print('generated independent fixtures in',directory)

if __name__=='__main__':
    generate(Path(__file__).with_name('data')/'parquet')
