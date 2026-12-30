## Benchmark report

**No change over 4%**

`ddf0165` (base) vs `d8028bb` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │               head.txt                │
                                       │ instructions/op │ instructions/op  vs base              │
ArrayEncode_Int32_1B/n=10                   1.661k ±  4%      1.683k ±  2%       ~ (p=0.180 n=6)
ArrayEncode_Int32_1B/n=100                  3.272k ±  1%      3.271k ±  1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_1B/n=1000                 21.89k ±  0%      21.88k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=10                   1.755k ±  2%      1.740k ±  1%       ~ (p=0.180 n=6)
ArrayEncode_Int32_2B/n=100                  3.934k ±  0%      3.930k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=1000                 28.40k ±  0%      28.39k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                 2.049k ±  1%      2.063k ±  0%  +0.70% (p=0.009 n=6)
ArrayEncode_Int32_Wide/n=100                7.042k ±  0%      7.039k ±  0%       ~ (p=0.307 n=6)
ArrayEncode_Int32_Wide/n=1000               59.48k ±  0%      59.49k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=10                   1.687k ±  2%      1.723k ±  2%       ~ (p=0.026 n=6)
ArrayEncode_Int64_1B/n=100                  3.271k ±  1%      3.279k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=1000                 21.89k ±  0%      21.91k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=10                   1.731k ±  1%      1.737k ±  2%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=100                  3.931k ±  1%      3.928k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=1000                 28.38k ±  0%      28.39k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=10                 2.496k ±  1%      2.494k ±  1%       ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=100                11.25k ±  0%      11.26k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=1000               101.2k ±  0%      101.1k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=10                   3.165k ±  5%      3.126k ±  3%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=100                  5.511k ±  2%      5.532k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=1000                 35.25k ±  1%      35.19k ±  0%       ~ (p=0.180 n=6)
ArrayDecode_Int32_2B/n=10                   3.173k ±  1%      3.189k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int32_2B/n=100                  8.533k ±  1%      8.543k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=1000                 71.20k ±  1%      71.13k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=10                 3.461k ±  1%      3.453k ±  2%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=100                12.12k ±  0%      12.12k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=1000               111.7k ±  0%      111.6k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int64_1B/n=10                   2.933k ±  1%      2.935k ±  1%       ~ (p=0.329 n=6)
ArrayDecode_Int64_1B/n=100                  5.519k ±  1%      5.515k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=1000                 34.68k ±  1%      34.73k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=10                   3.338k ±  1%      3.336k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=100                  8.698k ±  1%      8.678k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=1000                 73.67k ±  0%      73.58k ±  1%       ~ (p=0.065 n=6)
ArrayDecode_Int64_Wide/n=10                 4.303k ±  1%      4.303k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                20.60k ±  0%      20.62k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=1000               196.7k ±  0%      196.0k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Float32/n=10                    2.677k ±  2%      2.648k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Float32/n=100                   4.455k ±  2%      4.466k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=1000                  26.45k ±  0%      26.42k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=10                    2.748k ±  2%      2.751k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=100                   4.791k ±  0%      4.811k ±  1%       ~ (p=0.132 n=6)
ArrayDecode_Float64/n=1000                  29.09k ±  0%      29.13k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=10                       2.940k ±  2%      2.908k ±  1%       ~ (p=0.065 n=6)
ArrayDecode_Bool/n=100                      6.832k ±  1%      6.810k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=1000                     49.02k ±  1%      49.01k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                     4.656k ±  1%      4.672k ±  2%       ~ (p=0.310 n=6)
ArrayDecode_String/n=100                    20.17k ±  1%      20.09k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_String/n=1000                   183.3k ±  1%      183.1k ±  1%       ~ (p=0.589 n=6)
UnionMapEncode/long                         3.205k ±  7%      3.222k ±  5%       ~ (p=0.937 n=6)
UnionMapEncode/string                       2.712k ±  5%      2.700k ±  9%       ~ (p=0.909 n=6)
TypeConvertersDecode/hit                     573.3 ±  8%       579.2 ±  2%       ~ (p=0.310 n=6)
TypeConvertersDecode/miss                    429.1 ± 15%       428.9 ±  0%       ~ (p=0.028 n=6)
GenericDecodeWithConverter                  5.099k ±  1%      5.108k ±  2%       ~ (p=0.240 n=6)
NullableUnionConverterDecode/ptr            2.789k ±  3%      2.786k ±  3%       ~ (p=0.937 n=6)
NullableUnionConverterDecode/slice          2.715k ±  2%      2.713k ±  1%       ~ (p=0.699 n=6)
EmbeddedValDecode                           1.364k ±  2%      1.356k ±  2%       ~ (p=0.937 n=6)
EmbeddedPtrDecode                           1.352k ±  2%      1.374k ±  2%       ~ (p=0.589 n=6)
EmbeddedValEncode                           1.248k ±  9%      1.250k ±  8%       ~ (p=0.974 n=6)
EmbeddedPtrEncode                           1.249k ±  1%      1.262k ±  2%       ~ (p=0.093 n=6)
EnumArrayTextMarshalerEncode/10             5.083k ±  2%      5.117k ±  4%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/100            36.93k ±  0%      36.90k ±  0%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/1000           358.7k ±  0%      358.7k ±  1%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0                1.214k ±  5%      1.198k ±  6%       ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=2                1.227k ± 10%      1.255k ±  4%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=0              1.169k ±  7%      1.142k ±  9%       ~ (p=0.310 n=6)
EnumEncode/symbols=100/index=99             5.454k ±  1%      5.432k ±  2%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/10                 20.19k ±  2%      19.91k ±  4%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/100                174.6k ±  4%      173.7k ±  1%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/1000               2.177M ±  4%      2.184M ±  1%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/10                   9.335k ±  1%      9.351k ±  1%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/100                  69.09k ±  0%      69.17k ±  0%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/1000                 757.2k ±  0%      757.4k ±  1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                         12.02k ±  1%      12.04k ±  2%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                        94.76k ±  0%      94.81k ±  0%       ~ (p=0.394 n=6)
MapTimeKeyEncode/1000                       946.6k ±  1%      948.2k ±  0%       ~ (p=0.589 n=6)
SuperheroDecode                             3.966k ±  0%      3.963k ±  1%       ~ (p=1.000 n=6)
SuperheroEncode                             3.276k ±  2%      3.260k ±  1%       ~ (p=0.240 n=6)
PartialSuperheroDecode                      1.723k ±  1%      1.723k ±  1%       ~ (p=0.699 n=6)
SuperheroGenericDecode                      41.06k ±  2%      41.67k ±  1%       ~ (p=0.065 n=6)
SuperheroReadNext                           15.78k ±  2%      15.74k ±  7%       ~ (p=0.818 n=6)
SuperheroGenericEncode                      30.58k ±  1%      30.28k ±  2%       ~ (p=0.093 n=6)
SuperheroWriteFlush                         2.859k ±  2%      2.842k ±  1%       ~ (p=0.240 n=6)
MapDecode/n=10                              42.14k ±  1%      42.16k ±  0%       ~ (p=1.000 n=6)
MapDecode/n=50                              181.6k ±  1%      181.8k ±  1%       ~ (p=0.699 n=6)
MapDecode/n=200                             810.8k ±  1%      815.2k ±  1%       ~ (p=0.093 n=6)
MapGenericDecode/n=10                       127.8k ±  1%      127.1k ±  1%       ~ (p=0.310 n=6)
MapGenericDecode/n=50                       574.8k ±  1%      570.1k ±  1%       ~ (p=0.240 n=6)
MapGenericDecode/n=200                      2.354M ±  0%      2.350M ±  1%       ~ (p=0.180 n=6)
DecodeSlabSize/128                          70.47k ±  1%      70.42k ±  1%       ~ (p=0.937 n=6)
DecodeSlabSize/512                          65.86k ±  1%      65.92k ±  1%       ~ (p=0.937 n=6)
DecodeSlabSize/1024                         65.49k ±  1%      65.32k ±  0%       ~ (p=0.041 n=6)
DecodeSlabSize/4096                         65.05k ±  1%      64.95k ±  1%       ~ (p=0.818 n=6)
EncodeWriteBufSize/128                      50.05k ±  1%      50.05k ±  0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/512                      49.62k ±  1%      49.62k ±  0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024                     49.60k ±  0%      49.59k ±  0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/4096                     49.56k ±  0%      49.58k ±  0%       ~ (p=0.818 n=6)
DecodeReadBufSize/128                       78.44k ±  1%      78.00k ±  4%       ~ (p=0.394 n=6)
DecodeReadBufSize/512                       69.76k ±  1%      69.83k ±  1%       ~ (p=0.589 n=6)
DecodeReadBufSize/1024                      68.53k ±  0%      68.92k ±  1%       ~ (p=0.065 n=6)
DecodeReadBufSize/4096                      68.29k ±  1%      68.42k ±  1%       ~ (p=0.589 n=6)
NullableUnionPtrDecode                       980.5 ±  1%       992.3 ±  2%       ~ (p=0.981 n=6)
NullableUnionSliceDecode                    1.121k ±  1%      1.111k ±  2%       ~ (p=0.699 n=6)
SkipUnionRecordDecode                       1.642k ±  0%      1.641k ±  2%       ~ (p=0.394 n=6)
SkipRecursiveUnionDecode                    5.213k ±  0%      5.223k ±  0%       ~ (p=0.180 n=6)
RecursiveRecordDecode                       75.75k ±  1%      75.75k ±  1%       ~ (p=0.818 n=6)
RecursiveArrayDecode                        243.3k ±  1%      243.6k ±  1%       ~ (p=0.937 n=6)
ResolvedRecordDecode                        1.883k ±  1%      1.869k ±  1%       ~ (p=0.461 n=6)
RecursiveReadNext                           2.538M ±  3%      2.541M ± 10%       ~ (p=1.000 n=6)
LargeBlockDecode/long_array                 2.589M ±  1%      2.599M ±  1%       ~ (p=0.589 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=0.065 n=6)
LargeBlockDecode/generic_array              83.33M ±  0%      83.32M ±  0%       ~ (p=0.937 n=6)
LargeBlockDecode/map                        85.69M ±  0%      85.74M ±  0%       ~ (p=0.180 n=6)
UnionConverterEncoderBuild/2                85.80k ±  2%      84.16k ±  4%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/32               88.57k ±  1%      88.35k ±  1%       ~ (p=0.699 n=6)
UnionGenericDecode                          16.82k ±  1%      16.74k ±  1%       ~ (p=0.589 n=6)
UnionGenericEncode                          10.28k ±  3%      10.21k ±  2%       ~ (p=0.485 n=6)
UnionMapStructDecode                        13.64k ±  3%      13.48k ±  2%       ~ (p=0.310 n=6)
UnionResolvedStructDecode/registered        3.912k ±  1%      3.928k ±  1%       ~ (p=0.699 n=6)
UnionResolvedStructDecode/unregistered      12.70k ±  1%      12.58k ±  1%       ~ (p=0.310 n=6)
CodecBuildDisableCaching                    50.65k ±  2%      50.82k ±  3%       ~ (p=1.000 n=6)
SchemaParse                                 540.6k ±  1%      545.0k ±  2%       ~ (p=0.310 n=6)
geomean                                     19.81k            19.81k        -0.03%

                                       │    base.txt     │               head.txt                │
                                       │      B/op       │     B/op       vs base                │
ArrayEncode_Int32_1B/n=10                  40.00 ±  0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                 136.0 ±  0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000              1.148Ki ±  0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                  48.00 ±  0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                 232.0 ±  0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000              2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10                72.00 ±  0%       72.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100               440.0 ±  0%       440.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000            4.023Ki ±  0%     4.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                  40.00 ±  0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                 136.0 ±  0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000              1.148Ki ±  0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                  48.00 ±  0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                 232.0 ±  0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000              2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10                120.0 ±  0%       120.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100               920.0 ±  0%       920.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000            8.023Ki ±  0%     8.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000                850.0 ±  0%       849.0 ±  0%       ~ (p=0.355 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                885.0 ±  0%       884.0 ±  0%       ~ (p=0.359 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              911.0 ±  0%       910.5 ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                891.5 ±  0%       891.0 ±  0%       ~ (p=0.463 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                970.0 ±  0%       968.5 ±  1%       ~ (p=0.141 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.120Ki ±  1%     1.111Ki ±  3%       ~ (p=0.214 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 847.0 ±  0%       846.0 ±  0%       ~ (p=0.286 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 891.0 ±  0%       890.0 ±  0%       ~ (p=0.457 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    826.0 ±  0%       826.0 ±  0%       ~ (p=0.636 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.801Ki ±  0%     1.801Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.917Ki ±  0%     9.928Ki ±  1%       ~ (p=0.775 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ± 17%       6.000 ± 17%       ~ (p=1.000 n=6)
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ± 17%       ~ (p=0.455 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.50 ±  1%       73.50 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.396Ki ±  0%     4.396Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.50 ±  3%       ~ (p=0.182 n=6)
MapTextUnmarshalerDecode/10                648.0 ±  0%       648.5 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.885Ki ±  0%     4.885Ki ±  0%       ~ (p=0.998 n=6)
MapTextUnmarshalerDecode/1000            96.87Ki ±  0%     96.70Ki ±  0%       ~ (p=0.697 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.17Ki ±  1%     16.17Ki ±  1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.531Ki ±  0%     2.531Ki ±  0%       ~ (p=0.857 n=6)
MapTimeKeyEncode/1000                    34.47Ki ±  3%     34.47Ki ±  3%       ~ (p=1.000 n=6)
SuperheroDecode                            53.00 ±  2%       53.00 ±  0%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  1%       114.0 ±  0%       ~ (p=1.000 n=6)
PartialSuperheroDecode                     10.00 ±  0%       10.00 ± 10%       ~ (p=0.455 n=6)
SuperheroGenericDecode                   2.021Ki ±  0%     2.024Ki ±  0%       ~ (p=0.292 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.626Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±  1%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.748Ki ±  0%     2.749Ki ±  0%       ~ (p=0.721 n=6)
MapDecode/n=50                           11.25Ki ±  0%     11.25Ki ±  0%       ~ (p=0.455 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=0.455 n=6)
MapGenericDecode/n=10                    7.782Ki ±  0%     7.781Ki ±  0%       ~ (p=0.805 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.16Ki ±  0%       ~ (p=0.727 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.6Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.208Ki ±  0%     3.206Ki ±  0%       ~ (p=0.708 n=6)
DecodeSlabSize/512                       2.706Ki ±  0%     2.705Ki ±  0%       ~ (p=0.736 n=6)
DecodeSlabSize/1024                      2.639Ki ±  0%     2.640Ki ±  0%       ~ (p=0.725 n=6)
DecodeSlabSize/4096                      2.641Ki ±  0%     2.653Ki ±  1%       ~ (p=0.264 n=6)
EncodeWriteBufSize/128                     97.50 ±  4%       97.50 ±  5%       ~ (p=0.712 n=6)
EncodeWriteBufSize/512                     77.50 ±  6%       76.00 ±  3%       ~ (p=0.288 n=6)
EncodeWriteBufSize/1024                    73.50 ±  5%       72.50 ±  5%       ~ (p=0.470 n=6)
EncodeWriteBufSize/4096                    19.00 ±  5%       19.00 ±  5%       ~ (p=0.688 n=6)
DecodeReadBufSize/128                    4.162Ki ±  0%     4.162Ki ±  4%       ~ (p=0.610 n=6)
DecodeReadBufSize/512                    3.988Ki ±  1%     3.988Ki ±  0%       ~ (p=0.978 n=6)
DecodeReadBufSize/1024                   4.393Ki ±  0%     4.394Ki ±  0%       ~ (p=0.331 n=6)
DecodeReadBufSize/4096                   7.362Ki ±  0%     7.361Ki ±  0%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.558 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.028 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.253 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.407 n=6)
UnionConverterEncoderBuild/2             8.068Ki ±  1%     8.042Ki ±  0%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/32            8.230Ki ±  0%     8.235Ki ±  1%       ~ (p=0.937 n=6)
UnionGenericDecode                       1.254Ki ±  0%     1.256Ki ±  0%       ~ (p=0.372 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.5 ±  0%       ~ (p=0.892 n=6)
UnionResolvedStructDecode/registered       113.5 ±  0%       114.0 ±  0%       ~ (p=0.182 n=6)
UnionResolvedStructDecode/unregistered     901.0 ±  0%       901.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.785Ki ±  0%     3.785Ki ±  0%       ~ (p=0.989 n=6)
SchemaParse                              39.94Ki ±  0%     39.92Ki ±  0%       ~ (p=0.117 n=6)
geomean                                                ²                  -0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │   base.txt    │               head.txt               │
                                       │   allocs/op   │  allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ± 0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ± 0%      27.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ± 0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ± 0%      102.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ± 0%     1.002k ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ± 0%      36.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ± 0%      306.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     5.000 ± 0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            57.00 ± 0%      57.00 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.041k ± 0%     3.041k ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                        26.00 ± 0%      26.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ± 10%       ~ (p=1.000 n=6)
DecodeReadBufSize/512                     12.00 ± 0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    9.000 ± 0%      9.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 0%      123.0 ±  0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.50 ± 5%      52.00 ±  4%       ~ (p=0.253 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ±  0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ±  0%       ~ (p=0.316 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.5 ± 0%      202.5 ±  0%       ~ (p=1.000 n=6)
UnionGenericDecode                        24.00 ± 0%      24.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ±  0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ±  0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                 -0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.515M ± 1%       1.507M ± 1%       ~ (p=0.180 n=6)
ZstdEncodeDecodeLowEntropyLong        103.7k ± 2%       104.5k ± 2%       ~ (p=0.485 n=6)
ZstdEncodeDecodeHighEntropyLong       67.59k ± 2%       67.63k ± 3%       ~ (p=0.699 n=6)
geomean                               219.8k            220.0k       +0.10%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    36.66Ki ± 6%   37.30Ki ± 6%       ~ (p=0.390 n=6)
ZstdEncodeDecodeHighEntropyLong   36.72Ki ± 1%   36.56Ki ± 2%       ~ (p=0.331 n=6)
geomean                           60.95Ki        61.22Ki       +0.44%
¹ all samples are equal

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
DeflateEncode                     5.000 ± 0%   5.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           3.107        3.107       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.3k ± 0%       853.3k ± 0%       ~ (p=0.589 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.368 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.665 n=6)
Sum/BigEndian          53.36k ± 0%       53.37k ± 0%       ~ (p=0.509 n=6)
Sum/LittleEndian       53.36k ± 0%       53.34k ± 0%       ~ (p=0.240 n=6)
geomean                70.46k            70.46k       -0.01%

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
```

</details>

> Instruction counts don't depend on the machine's load, but can't show slower use of memory.
> To measure time, run this workflow by hand with **timing** on.
