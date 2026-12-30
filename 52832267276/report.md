## Benchmark report

**No change over 3%**

`9fc1c41` (base) vs `f509924` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                  │    base.txt     │               head.txt                │
                                  │ instructions/op │ instructions/op  vs base              │
ArrayEncode_Int32_1B/n=10               1.654k ± 1%      1.662k ±  1%       ~ (p=0.420 n=6)
ArrayEncode_Int32_1B/n=100              3.274k ± 0%      3.279k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=1000             21.89k ± 0%      21.88k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=10               1.729k ± 1%      1.729k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=100              3.922k ± 0%      3.923k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=1000             28.42k ± 0%      28.43k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10             2.050k ± 0%      2.048k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=100            7.034k ± 1%      7.043k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=1000           59.42k ± 0%      59.41k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=10               1.673k ± 1%      1.664k ±  1%       ~ (p=0.331 n=6)
ArrayEncode_Int64_1B/n=100              3.265k ± 0%      3.269k ±  1%       ~ (p=0.368 n=6)
ArrayEncode_Int64_1B/n=1000             21.90k ± 0%      21.90k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=10               1.729k ± 0%      1.730k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=100              3.921k ± 0%      3.926k ±  0%       ~ (p=0.165 n=6)
ArrayEncode_Int64_2B/n=1000             28.38k ± 0%      28.34k ±  0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_Wide/n=10             2.493k ± 0%      2.489k ±  0%       ~ (p=0.197 n=6)
ArrayEncode_Int64_Wide/n=100            11.26k ± 0%      11.24k ±  0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_Wide/n=1000           101.1k ± 0%      101.1k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=10               2.713k ± 4%      2.737k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=100              5.119k ± 0%      5.125k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=1000             32.48k ± 1%      32.42k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=10               2.818k ± 1%      2.817k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=100              8.139k ± 0%      8.156k ±  0%       ~ (p=0.093 n=6)
ArrayDecode_Int32_2B/n=1000             68.37k ± 0%      68.11k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=10             3.124k ± 0%      3.114k ±  0%       ~ (p=0.331 n=6)
ArrayDecode_Int32_Wide/n=100            11.70k ± 0%      11.71k ±  0%       ~ (p=0.660 n=6)
ArrayDecode_Int32_Wide/n=1000           108.4k ± 0%      108.7k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=10               2.926k ± 2%      2.911k ±  2%       ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=100              5.450k ± 1%      5.434k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=1000             33.26k ± 0%      33.30k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=10               2.954k ± 0%      2.947k ±  0%       ~ (p=0.065 n=6)
ArrayDecode_Int64_2B/n=100              8.296k ± 1%      8.270k ±  0%       ~ (p=0.225 n=6)
ArrayDecode_Int64_2B/n=1000             68.78k ± 0%      68.62k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=10             3.911k ± 0%      3.911k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=100            19.87k ± 0%      19.89k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=1000           187.2k ± 0%      187.4k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=10                2.386k ± 2%      2.374k ±  2%       ~ (p=0.457 n=6)
ArrayDecode_Float32/n=100               4.124k ± 1%      4.082k ±  2%       ~ (p=0.485 n=6)
ArrayDecode_Float32/n=1000              23.67k ± 1%      23.73k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Float64/n=10                2.418k ± 1%      2.448k ±  1%       ~ (p=0.065 n=6)
ArrayDecode_Float64/n=100               4.420k ± 3%      4.477k ±  2%       ~ (p=0.065 n=6)
ArrayDecode_Float64/n=1000              26.25k ± 0%      26.27k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=10                   2.632k ± 3%      2.660k ±  3%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=100                  6.459k ± 1%      6.457k ±  2%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=1000                 46.31k ± 0%      46.14k ±  1%       ~ (p=0.132 n=6)
ArrayDecode_String/n=10                 4.593k ± 1%      4.586k ±  3%       ~ (p=0.818 n=6)
ArrayDecode_String/n=100                21.61k ± 0%      21.50k ±  0%  -0.51% (p=0.009 n=6)
ArrayDecode_String/n=1000               197.2k ± 0%      197.1k ±  0%       ~ (p=0.937 n=6)
EmbeddedValDecode                       1.415k ± 3%      1.414k ±  4%       ~ (p=0.589 n=6)
EmbeddedPtrDecode                       1.343k ± 6%      1.369k ±  4%       ~ (p=0.180 n=6)
EmbeddedValEncode                       1.258k ± 3%      1.270k ±  6%       ~ (p=0.310 n=6)
EmbeddedPtrEncode                       1.236k ± 3%      1.248k ±  2%       ~ (p=0.563 n=6)
EnumArrayTextMarshalerEncode/10         5.040k ± 3%      5.063k ±  1%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/100        36.87k ± 0%      36.91k ±  0%       ~ (p=0.180 n=6)
EnumArrayTextMarshalerEncode/1000       357.9k ± 0%      357.9k ±  0%       ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=0            1.151k ± 3%      1.135k ±  4%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=2            1.210k ± 2%      1.202k ±  2%       ~ (p=0.515 n=6)
EnumEncode/symbols=100/index=0          1.159k ± 2%      1.146k ±  1%       ~ (p=0.132 n=6)
EnumEncode/symbols=100/index=99         5.402k ± 0%      5.407k ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10             17.50k ± 5%      17.70k ±  2%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/100            151.8k ± 3%      151.5k ±  3%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000           1.920M ± 1%      1.927M ±  2%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/10               8.740k ± 1%      8.812k ±  1%       ~ (p=0.132 n=6)
MapTextMarshalerEncode/100              64.46k ± 0%      64.55k ±  0%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/1000             709.1k ± 0%      708.6k ±  0%       ~ (p=0.589 n=6)
MapTimeKeyEncode/10                     11.28k ± 1%      11.33k ±  1%       ~ (p=0.699 n=6)
MapTimeKeyEncode/100                    88.79k ± 0%      88.74k ±  0%       ~ (p=0.818 n=6)
MapTimeKeyEncode/1000                   885.4k ± 0%      885.7k ±  0%       ~ (p=0.699 n=6)
SuperheroDecode                         3.605k ± 1%      3.623k ±  2%       ~ (p=0.180 n=6)
SuperheroEncode                         3.209k ± 1%      3.209k ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                  1.656k ± 1%      1.651k ±  4%       ~ (p=0.937 n=6)
SuperheroGenericDecode                  40.96k ± 5%      40.94k ±  2%       ~ (p=0.589 n=6)
SuperheroGenericEncode                  5.093k ± 2%      5.031k ±  3%       ~ (p=0.699 n=6)
SuperheroWriteFlush                     2.799k ± 1%      2.800k ±  1%       ~ (p=0.675 n=6)
MapDecode/n=10                          40.24k ± 1%      40.35k ±  1%       ~ (p=0.485 n=6)
MapDecode/n=50                          178.3k ± 1%      177.7k ±  1%       ~ (p=0.485 n=6)
MapDecode/n=200                         790.8k ± 1%      789.7k ±  1%       ~ (p=0.132 n=6)
MapGenericDecode/n=10                   123.6k ± 2%      122.7k ±  2%       ~ (p=0.818 n=6)
MapGenericDecode/n=50                   564.1k ± 1%      561.9k ±  1%       ~ (p=0.485 n=6)
MapGenericDecode/n=200                  2.321M ± 1%      2.313M ±  1%       ~ (p=0.394 n=6)
DecodeSlabSize/128                      69.47k ± 1%      69.38k ±  0%       ~ (p=0.699 n=6)
DecodeSlabSize/512                      65.22k ± 1%      65.23k ±  0%       ~ (p=0.699 n=6)
DecodeSlabSize/1024                     64.52k ± 0%      64.67k ±  0%       ~ (p=0.310 n=6)
DecodeSlabSize/4096                     64.35k ± 0%      64.27k ±  0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/128                  48.62k ± 0%      48.61k ±  0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/512                  48.26k ± 0%      48.25k ±  0%       ~ (p=0.240 n=6)
EncodeWriteBufSize/1024                 48.26k ± 0%      48.25k ±  0%       ~ (p=0.394 n=6)
EncodeWriteBufSize/4096                 48.23k ± 0%      48.23k ±  0%       ~ (p=0.937 n=6)
DecodeReadBufSize/128                   76.38k ± 1%      76.32k ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/512                   68.83k ± 0%      68.92k ±  0%       ~ (p=0.180 n=6)
DecodeReadBufSize/1024                  67.67k ± 0%      67.61k ±  1%       ~ (p=0.394 n=6)
DecodeReadBufSize/4096                  67.55k ± 0%      67.50k ±  0%       ~ (p=0.818 n=6)
NullableUnionPtrDecode                   995.4 ± 6%       995.2 ±  5%       ~ (p=0.937 n=6)
NullableUnionSliceDecode                1.063k ± 5%      1.048k ± 11%       ~ (p=0.310 n=6)
SkipUnionRecordDecode                   1.600k ± 2%      1.589k ±  1%       ~ (p=0.455 n=6)
SkipRecursiveUnionDecode                3.955k ± 1%      3.941k ±  0%       ~ (p=0.310 n=6)
UnionConverterEncoderBuild/2            80.31k ± 1%      80.64k ±  1%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/32           82.76k ± 2%      82.59k ±  1%       ~ (p=0.394 n=6)
geomean                                 15.34k           15.34k        -0.01%

                                  │    base.txt     │               head.txt               │
                                  │      B/op       │     B/op      vs base                │
ArrayEncode_Int32_1B/n=10             40.00 ±  0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100            136.0 ±  0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000         1.148Ki ±  0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10             48.00 ±  0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100            232.0 ±  0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000         2.023Ki ±  0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10           72.00 ±  0%       72.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100          440.0 ±  0%       440.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000       4.023Ki ±  0%     4.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10             40.00 ±  0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100            136.0 ±  0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000         1.148Ki ±  0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10             48.00 ±  0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100            232.0 ±  0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000         2.023Ki ±  0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10           120.0 ±  0%       120.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100          920.0 ±  0%       920.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000       8.023Ki ±  0%     8.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10             696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100            696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000           717.0 ±  0%       717.0 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10             696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100            696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000           736.0 ±  0%       735.0 ± 0%       ~ (p=0.061 n=6)
ArrayDecode_Int32_Wide/n=10           696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         750.0 ±  0%       750.0 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10             696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           738.0 ±  0%       738.5 ± 1%       ~ (p=0.346 n=6)
ArrayDecode_Int64_2B/n=10             696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           777.0 ±  0%       777.0 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=10           696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000         866.0 ±  0%       866.0 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=10              696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            715.0 ±  0%       715.5 ± 0%       ~ (p=0.076 n=6)
ArrayDecode_Float64/n=10              696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            737.0 ±  0%       737.0 ± 0%       ~ (p=0.864 n=6)
ArrayDecode_Bool/n=10                 696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                696.0 ±  0%       696.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               705.0 ±  0%       705.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10             1.680Ki ±  0%     1.680Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.689Ki ±  0%     1.689Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000           9.345Ki ±  0%     9.345Ki ± 2%       ~ (p=1.000 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.00 ±  0%       73.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.345Ki ±  0%     4.345Ki ± 0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        20.00 ±  5%       20.00 ± 5%       ~ (p=1.000 n=6)
EnumEncode/symbols=100/index=99       33.50 ±  7%       34.00 ± 3%       ~ (p=0.470 n=6)
MapTextUnmarshalerDecode/10           644.0 ±  0%       644.0 ± 0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100        4.878Ki ±  0%     4.878Ki ± 0%       ~ (p=0.827 n=6)
MapTextUnmarshalerDecode/1000       96.84Ki ±  0%     96.83Ki ± 0%       ~ (p=0.182 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.19Ki ±  0%     15.19Ki ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                2.496Ki ±  0%     2.496Ki ± 0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000               29.91Ki ±  0%     29.61Ki ± 1%       ~ (p=0.061 n=6)
SuperheroDecode                       50.00 ±  0%       50.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                       114.0 ±  1%       114.0 ± 1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                9.000 ± 11%      10.000 ± 0%       ~ (p=0.061 n=6)
SuperheroGenericDecode              2.031Ki ±  0%     2.030Ki ± 0%       ~ (p=0.571 n=6)
SuperheroGenericEncode                82.00 ±  0%       82.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                   0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.731Ki ±  0%     2.732Ki ± 0%       ~ (p=0.658 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.24Ki ± 0%       ~ (p=1.000 n=6)
MapDecode/n=200                     54.64Ki ±  0%     54.64Ki ± 0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10               7.758Ki ±  0%     7.759Ki ± 0%       ~ (p=0.961 n=6)
MapGenericDecode/n=50               34.17Ki ±  0%     34.14Ki ± 0%       ~ (p=0.139 n=6)
MapGenericDecode/n=200              149.4Ki ±  0%     149.5Ki ± 0%       ~ (p=0.424 n=6)
DecodeSlabSize/128                  3.171Ki ±  0%     3.170Ki ± 0%       ~ (p=0.489 n=6)
DecodeSlabSize/512                  2.669Ki ±  0%     2.668Ki ± 0%       ~ (p=0.545 n=6)
DecodeSlabSize/1024                 2.602Ki ±  0%     2.603Ki ± 0%       ~ (p=0.630 n=6)
DecodeSlabSize/4096                 2.603Ki ±  0%     2.603Ki ± 0%       ~ (p=0.519 n=6)
EncodeWriteBufSize/128                61.50 ±  2%       61.00 ± 3%       ~ (p=0.803 n=6)
EncodeWriteBufSize/512                43.00 ±  2%       42.00 ± 2%       ~ (p=0.405 n=6)
EncodeWriteBufSize/1024               41.00 ±  0%       41.00 ± 2%       ~ (p=0.455 n=6)
EncodeWriteBufSize/4096               11.00 ±  0%       11.00 ± 9%       ~ (p=1.000 n=6)
DecodeReadBufSize/128               4.010Ki ±  0%     4.010Ki ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/512               3.842Ki ±  0%     3.843Ki ± 0%       ~ (p=0.567 n=6)
DecodeReadBufSize/1024              4.248Ki ±  0%     4.248Ki ± 0%       ~ (p=0.716 n=6)
DecodeReadBufSize/4096              7.217Ki ±  0%     7.217Ki ± 0%       ~ (p=0.758 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ±  0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionConverterEncoderBuild/2        7.836Ki ±  1%     7.843Ki ± 1%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32       8.029Ki ±  0%     8.019Ki ± 0%       ~ (p=0.258 n=6)
geomean                                           ²                 +0.08%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                  │   base.txt    │              head.txt               │
                                  │   allocs/op   │  allocs/op   vs base                │
ArrayEncode_Int32_1B/n=10            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100         2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000        2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100         2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000        2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100         4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000        4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100         4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000        4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10             4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10             4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000              4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10              5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100             6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000            27.00 ± 0%      27.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                    1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                    1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10      12.00 ± 0%      12.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100     102.0 ± 0%      102.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   1.002k ± 0%     1.002k ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0         2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2         2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0       2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99      2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10          36.00 ± 0%      36.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100         306.0 ± 0%      306.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000       3.020k ± 0%     3.020k ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10            14.00 ± 0%      14.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100           104.0 ± 0%      104.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         1.004k ± 0%     1.004k ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                  4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                      1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode               60.00 ± 0%      60.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode               3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                       56.00 ± 0%      56.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                       218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                      830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                176.0 ± 0%      176.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200              3.040k ± 0%     3.040k ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                   25.00 ± 0%      25.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                   5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                  3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                  1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024              0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096              0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                11.00 ± 0%      11.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024               8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096               7.000 ± 0%      7.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode             0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode             0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionConverterEncoderBuild/2         200.0 ± 1%      200.0 ± 1%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32        200.0 ± 0%      200.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                         ²                +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
ZstdEncodeDecodeLowEntropyLong        100.8k ± 2%       103.1k ± 2%  +2.31% (p=0.002 n=6)
ZstdEncodeDecodeHighEntropyLong       66.97k ± 2%       66.39k ± 1%       ~ (p=0.065 n=6)
geomean                               82.16k            82.75k       +0.71%

                                │   base.txt   │              head.txt              │
                                │     B/op     │     B/op      vs base              │
ZstdEncodeDecodeLowEntropyLong    29.09Ki ± 2%   29.23Ki ± 4%       ~ (p=0.394 n=6)
ZstdEncodeDecodeHighEntropyLong   34.74Ki ± 0%   34.25Ki ± 1%  -1.39% (p=0.004 n=6)
geomean                           31.79Ki        31.64Ki       -0.46%

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.449        2.449       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.0k ± 0%       853.0k ± 0%       ~ (p=0.937 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.515 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.169 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.816 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.180 n=6)
geomean                70.44k            70.44k       +0.00%

                 │   base.txt   │              head.txt              │
                 │     B/op     │    B/op     vs base                │
Crc64/64KB         0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Crc64/4KB          0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Crc64/1KB          0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Sum/BigEndian      0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Sum/LittleEndian   0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                       ²               +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                 │   base.txt   │              head.txt              │
                 │  allocs/op   │ allocs/op   vs base                │
Crc64/64KB         0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Crc64/4KB          0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Crc64/1KB          0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Sum/BigEndian      0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Sum/LittleEndian   0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                       ²               +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/soe
                   │    base.txt     │               head.txt                │
                   │ instructions/op │ instructions/op  vs base              │
EncodeSmall              1.026k ± 0%       1.026k ± 0%       ~ (p=0.714 n=6)
EncodeRecord             1.284k ± 1%       1.283k ± 3%       ~ (p=0.942 n=6)
AppendEncodeSmall         860.4 ± 0%        860.3 ± 3%       ~ (p=0.924 n=6)
AppendEncodeRecord       1.100k ± 0%       1.100k ± 2%       ~ (p=0.558 n=6)
geomean                  1.057k            1.057k       -0.03%

                   │  base.txt  │              head.txt              │
                   │    B/op    │    B/op     vs base                │
EncodeSmall          16.00 ± 0%   16.00 ± 0%       ~ (p=1.000 n=6) ¹
EncodeRecord         24.00 ± 0%   24.00 ± 0%       ~ (p=1.000 n=6) ¹
AppendEncodeSmall    1.000 ± 0%   1.000 ± 0%       ~ (p=1.000 n=6) ¹
AppendEncodeRecord   8.000 ± 0%   8.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean              7.445        7.445       +0.00%
¹ all samples are equal

                   │  base.txt  │              head.txt              │
                   │ allocs/op  │ allocs/op   vs base                │
EncodeSmall          2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeRecord         2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
AppendEncodeSmall    1.000 ± 0%   1.000 ± 0%       ~ (p=1.000 n=6) ¹
AppendEncodeRecord   1.000 ± 0%   1.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean              1.414        1.414       +0.00%
¹ all samples are equal
```

</details>

> Instruction counts don't depend on the machine's load, but can't show slower use of memory.
> To measure time, run this workflow by hand with **timing** on.
