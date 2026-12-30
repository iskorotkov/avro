## Benchmark report

**No change over 3%**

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
ArrayEncode_Int32_1B/n=10                   1.668k ±  3%      1.667k ±  2%       ~ (p=1.000 n=6)
ArrayEncode_Int32_1B/n=100                  3.273k ±  1%      3.271k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=1000                 21.89k ±  0%      21.90k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=10                   1.743k ±  1%      1.752k ±  2%       ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=100                  3.930k ±  0%      3.930k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=1000                 28.39k ±  1%      28.44k ±  1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=10                 2.051k ±  0%      2.047k ±  1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=100                7.037k ±  0%      7.042k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=1000               59.58k ±  0%      59.52k ±  0%       ~ (p=0.258 n=6)
ArrayEncode_Int64_1B/n=10                   1.713k ±  3%      1.699k ±  2%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=100                  3.270k ±  2%      3.262k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=1000                 21.93k ±  0%      21.90k ±  0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_2B/n=10                   1.734k ±  1%      1.733k ±  2%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=100                  3.924k ±  0%      3.920k ±  0%       ~ (p=0.563 n=6)
ArrayEncode_Int64_2B/n=1000                 28.38k ±  0%      28.38k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=10                 2.493k ±  1%      2.503k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_Wide/n=100                11.26k ±  0%      11.26k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=1000               101.3k ±  0%      101.2k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=10                   3.148k ±  3%      3.169k ±  5%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=100                  5.534k ±  1%      5.565k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=1000                 35.18k ±  0%      35.24k ±  0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=10                   3.197k ±  1%      3.195k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=100                  8.562k ±  1%      8.560k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=1000                 71.12k ±  0%      71.09k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=10                 3.467k ±  1%      3.478k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=100                12.12k ±  0%      12.10k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%      111.5k ±  0%       ~ (p=0.041 n=6)
ArrayDecode_Int64_1B/n=10                   2.941k ±  1%      2.929k ±  3%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=100                  5.537k ±  0%      5.524k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=1000                 34.64k ±  1%      34.62k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=10                   3.361k ±  2%      3.351k ±  2%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=100                  8.712k ±  1%      8.710k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=1000                 73.53k ±  0%      73.43k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10                 4.302k ±  1%      4.302k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100                20.61k ±  1%      20.60k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=1000               196.4k ±  0%      196.4k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=10                    2.647k ±  1%      2.667k ±  1%       ~ (p=0.132 n=6)
ArrayDecode_Float32/n=100                   4.470k ±  1%      4.459k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=1000                  26.31k ±  0%      26.31k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=10                    2.779k ±  2%      2.774k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=100                   4.805k ±  1%      4.805k ±  1%       ~ (p=0.554 n=6)
ArrayDecode_Float64/n=1000                  28.97k ±  1%      29.02k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=10                       2.948k ±  2%      2.919k ±  1%       ~ (p=0.132 n=6)
ArrayDecode_Bool/n=100                      6.801k ±  0%      6.823k ±  1%       ~ (p=0.093 n=6)
ArrayDecode_Bool/n=1000                     48.75k ±  1%      48.86k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                     4.679k ±  1%      4.640k ±  1%  -0.82% (p=0.009 n=6)
ArrayDecode_String/n=100                    20.10k ±  0%      20.17k ±  0%       ~ (p=0.065 n=6)
ArrayDecode_String/n=1000                   183.2k ±  1%      183.0k ±  1%       ~ (p=0.699 n=6)
UnionMapEncode/long                         3.202k ± 10%      3.191k ±  6%       ~ (p=0.818 n=6)
UnionMapEncode/string                       2.703k ±  7%      2.841k ±  9%       ~ (p=0.240 n=6)
TypeConvertersDecode/hit                     572.6 ±  1%       573.7 ±  3%       ~ (p=0.606 n=6)
TypeConvertersDecode/miss                    429.1 ±  0%       429.1 ± 15%       ~ (p=0.344 n=6)
GenericDecodeWithConverter                  5.113k ±  1%      5.131k ±  2%       ~ (p=0.589 n=6)
NullableUnionConverterDecode/ptr            2.789k ±  2%      2.791k ±  4%       ~ (p=0.734 n=6)
NullableUnionConverterDecode/slice          2.704k ±  0%      2.711k ±  1%       ~ (p=0.180 n=6)
EmbeddedValDecode                           1.341k ±  1%      1.341k ±  2%       ~ (p=0.855 n=6)
EmbeddedPtrDecode                           1.364k ±  1%      1.364k ±  1%       ~ (p=0.937 n=6)
EmbeddedValEncode                           1.258k ±  2%      1.254k ±  9%       ~ (p=0.818 n=6)
EmbeddedPtrEncode                           1.248k ±  1%      1.238k ± 10%       ~ (p=0.965 n=6)
EnumArrayTextMarshalerEncode/10             5.145k ±  2%      5.147k ±  1%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100            37.00k ±  0%      36.99k ±  0%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/1000           358.4k ±  0%      358.8k ±  0%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=0                1.176k ±  5%      1.227k ±  7%       ~ (p=0.132 n=6)
EnumEncode/symbols=3/index=2                1.239k ±  6%      1.314k ±  8%       ~ (p=0.394 n=6)
EnumEncode/symbols=100/index=0              1.148k ±  8%      1.196k ±  5%       ~ (p=0.394 n=6)
EnumEncode/symbols=100/index=99             5.420k ±  1%      5.427k ±  2%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/10                 19.83k ±  4%      20.13k ±  2%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/100                174.0k ±  3%      174.7k ±  4%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000               2.136M ±  4%      2.158M ±  4%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/10                   9.352k ±  1%      9.412k ±  1%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/100                  69.17k ±  0%      69.05k ±  0%       ~ (p=0.180 n=6)
MapTextMarshalerEncode/1000                 757.6k ±  0%      757.6k ±  1%       ~ (p=0.818 n=6)
MapTimeKeyEncode/10                         12.07k ±  1%      12.07k ±  1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                        94.86k ±  0%      95.03k ±  0%       ~ (p=0.310 n=6)
MapTimeKeyEncode/1000                       946.9k ±  0%      949.5k ±  0%       ~ (p=0.240 n=6)
SuperheroDecode                             3.993k ±  1%      3.967k ±  1%       ~ (p=0.132 n=6)
SuperheroEncode                             3.272k ±  1%      3.277k ±  2%       ~ (p=0.818 n=6)
PartialSuperheroDecode                      1.723k ±  1%      1.700k ±  1%       ~ (p=0.193 n=6)
SuperheroGenericDecode                      41.69k ±  2%      41.67k ±  1%       ~ (p=1.000 n=6)
SuperheroReadNext                           15.65k ±  3%      15.67k ±  7%       ~ (p=0.699 n=6)
SuperheroGenericEncode                      30.65k ±  1%      30.85k ±  1%       ~ (p=0.240 n=6)
SuperheroWriteFlush                         2.860k ±  1%      2.864k ±  3%       ~ (p=0.485 n=6)
MapDecode/n=10                              42.15k ±  0%      42.24k ±  1%       ~ (p=0.394 n=6)
MapDecode/n=50                              182.6k ±  1%      181.1k ±  1%       ~ (p=0.240 n=6)
MapDecode/n=200                             813.2k ±  1%      812.9k ±  1%       ~ (p=0.699 n=6)
MapGenericDecode/n=10                       127.0k ±  1%      128.0k ±  1%       ~ (p=0.093 n=6)
MapGenericDecode/n=50                       568.2k ±  2%      573.1k ±  1%       ~ (p=0.394 n=6)
MapGenericDecode/n=200                      2.352M ±  1%      2.363M ±  1%       ~ (p=0.485 n=6)
DecodeSlabSize/128                          70.40k ±  1%      70.40k ±  1%       ~ (p=0.818 n=6)
DecodeSlabSize/512                          65.81k ±  1%      65.91k ±  1%       ~ (p=0.394 n=6)
DecodeSlabSize/1024                         65.37k ±  1%      65.46k ±  1%       ~ (p=0.937 n=6)
DecodeSlabSize/4096                         64.99k ±  1%      65.09k ±  1%       ~ (p=0.818 n=6)
EncodeWriteBufSize/128                      50.03k ±  0%      50.06k ±  1%       ~ (p=0.589 n=6)
EncodeWriteBufSize/512                      49.58k ±  0%      49.60k ±  0%       ~ (p=0.093 n=6)
EncodeWriteBufSize/1024                     49.58k ±  0%      49.58k ±  0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/4096                     49.54k ±  0%      49.59k ±  0%       ~ (p=0.132 n=6)
DecodeReadBufSize/128                       78.04k ±  0%      78.01k ±  1%       ~ (p=1.000 n=6)
DecodeReadBufSize/512                       69.84k ±  1%      69.89k ±  1%       ~ (p=0.699 n=6)
DecodeReadBufSize/1024                      68.50k ±  1%      68.57k ±  1%       ~ (p=0.818 n=6)
DecodeReadBufSize/4096                      68.51k ±  1%      68.55k ±  1%       ~ (p=0.937 n=6)
NullableUnionPtrDecode                       980.2 ±  4%       980.5 ±  1%       ~ (p=0.675 n=6)
NullableUnionSliceDecode                    1.110k ±  2%      1.123k ±  1%       ~ (p=0.264 n=6)
SkipUnionRecordDecode                       1.642k ±  1%      1.642k ±  2%       ~ (p=0.868 n=6)
SkipRecursiveUnionDecode                    5.222k ±  0%      5.222k ±  0%       ~ (p=0.907 n=6)
RecursiveRecordDecode                       76.31k ±  2%      76.09k ±  1%       ~ (p=0.310 n=6)
RecursiveArrayDecode                        243.6k ±  1%      243.1k ±  0%       ~ (p=0.132 n=6)
ResolvedRecordDecode                        1.883k ±  1%      1.872k ±  1%       ~ (p=0.699 n=6)
RecursiveReadNext                           2.472M ±  4%      2.501M ±  7%       ~ (p=0.485 n=6)
LargeBlockDecode/long_array                 2.600M ±  0%      2.600M ±  1%       ~ (p=0.818 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=0.818 n=6)
LargeBlockDecode/generic_array              83.34M ±  0%      83.34M ±  0%       ~ (p=0.818 n=6)
LargeBlockDecode/map                        85.73M ±  0%      85.63M ±  0%       ~ (p=0.240 n=6)
UnionConverterEncoderBuild/2                85.41k ±  1%      85.37k ±  2%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32               88.70k ±  1%      88.57k ±  1%       ~ (p=0.818 n=6)
UnionGenericDecode                          16.80k ±  1%      16.88k ±  1%       ~ (p=0.485 n=6)
UnionGenericEncode                          10.27k ±  3%      10.37k ±  2%       ~ (p=0.589 n=6)
UnionMapStructDecode                        13.59k ±  1%      13.68k ±  2%       ~ (p=0.310 n=6)
UnionResolvedStructDecode/registered        3.951k ±  1%      3.955k ±  2%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/unregistered      12.69k ±  1%      12.77k ±  2%       ~ (p=0.589 n=6)
CodecBuildDisableCaching                    50.66k ±  4%      50.50k ±  3%       ~ (p=0.240 n=6)
SchemaParse                                 543.0k ±  2%      544.7k ±  2%       ~ (p=0.818 n=6)
geomean                                     19.80k            19.85k        +0.23%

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
ArrayDecode_Int32_1B/n=1000                847.0 ±  0%       848.0 ±  0%       ~ (p=0.316 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                880.0 ±  2%       877.5 ±  0%       ~ (p=0.080 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              901.5 ±  0%       903.0 ±  0%       ~ (p=0.294 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                884.5 ±  0%       885.5 ±  0%       ~ (p=0.848 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                956.5 ±  1%       955.5 ±  1%       ~ (p=0.463 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.085Ki ±  0%     1.087Ki ±  1%       ~ (p=0.680 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 843.5 ±  0%       843.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=1000                 885.0 ±  0%       884.5 ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  0%       824.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.819Ki ±  0%     9.827Ki ±  0%       ~ (p=0.556 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.5 ±  0%       ~ (p=0.545 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ± 17%       6.000 ± 17%       ~ (p=1.000 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  1%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=0.455 n=6)
EnumArrayTextMarshalerEncode/1000        4.387Ki ±  0%     4.393Ki ±  0%       ~ (p=0.177 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                649.0 ±  0%       648.5 ±  0%       ~ (p=0.896 n=6)
MapTextUnmarshalerDecode/100             4.885Ki ±  0%     4.882Ki ±  0%       ~ (p=0.994 n=6)
MapTextUnmarshalerDecode/1000            96.67Ki ±  0%     96.67Ki ±  0%       ~ (p=0.455 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.36Ki ±  0%     16.36Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.530Ki ±  0%     2.531Ki ±  0%       ~ (p=0.236 n=6)
MapTimeKeyEncode/1000                    35.04Ki ±  2%     35.04Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            53.00 ±  2%       53.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ± 10%       10.00 ± 10%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.022Ki ±  0%     2.023Ki ±  1%       ~ (p=0.253 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.626Ki ±  0%       ~ (p=0.494 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.749Ki ±  0%     2.749Ki ±  0%       ~ (p=0.983 n=6)
MapDecode/n=50                           11.23Ki ±  0%     11.25Ki ±  0%       ~ (p=0.281 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                    7.788Ki ±  0%     7.788Ki ±  0%       ~ (p=0.857 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.16Ki ±  0%       ~ (p=0.050 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.3Ki ±  0%       ~ (p=0.080 n=6)
DecodeSlabSize/128                       3.206Ki ±  0%     3.204Ki ±  0%       ~ (p=0.201 n=6)
DecodeSlabSize/512                       2.703Ki ±  0%     2.702Ki ±  0%       ~ (p=0.857 n=6)
DecodeSlabSize/1024                      2.636Ki ±  0%     2.634Ki ±  0%       ~ (p=0.368 n=6)
DecodeSlabSize/4096                      2.632Ki ±  1%     2.636Ki ±  0%       ~ (p=0.805 n=6)
EncodeWriteBufSize/128                     91.00 ± 15%       89.50 ±  7%       ~ (p=0.472 n=6)
EncodeWriteBufSize/512                     73.00 ±  3%       72.50 ±  3%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024                    68.50 ±  2%       69.00 ±  3%       ~ (p=0.316 n=6)
EncodeWriteBufSize/4096                    18.00 ±  0%       18.00 ±  6%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.158Ki ±  0%     4.158Ki ±  0%       ~ (p=0.987 n=6)
DecodeReadBufSize/512                    3.985Ki ±  0%     3.986Ki ±  0%       ~ (p=0.158 n=6)
DecodeReadBufSize/1024                   4.390Ki ±  0%     4.391Ki ±  0%       ~ (p=0.346 n=6)
DecodeReadBufSize/4096                   7.359Ki ±  0%     7.359Ki ±  0%       ~ (p=0.494 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.565 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.5Ki ±  0%     721.6Ki ±  0%       ~ (p=0.113 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.383 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.727 n=6)
UnionConverterEncoderBuild/2             8.044Ki ±  1%     8.058Ki ±  1%       ~ (p=0.589 n=6)
UnionConverterEncoderBuild/32            8.221Ki ±  0%     8.240Ki ±  1%       ~ (p=0.818 n=6)
UnionGenericDecode                       1.255Ki ±  0%     1.255Ki ±  0%       ~ (p=0.576 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       917.5 ±  0%       918.0 ±  0%       ~ (p=0.394 n=6)
UnionResolvedStructDecode/registered       114.0 ±  1%       114.0 ±  2%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     901.0 ±  0%       901.5 ±  0%       ~ (p=0.364 n=6)
CodecBuildDisableCaching                 3.784Ki ±  0%     3.786Ki ±  0%       ~ (p=0.275 n=6)
SchemaParse                              39.93Ki ±  0%     39.94Ki ±  0%       ~ (p=0.067 n=6)
geomean                                                ²                  -0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │   base.txt    │              head.txt               │
                                       │   allocs/op   │  allocs/op   vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ± 0%      27.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ± 0%      12.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ± 0%      102.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ± 0%     1.002k ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ± 0%      36.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ± 0%      306.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            57.00 ± 0%      57.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.041k ± 0%     3.040k ± 0%       ~ (p=0.080 n=6)
DecodeSlabSize/128                        26.00 ± 0%      26.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ± 0%      12.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    9.000 ± 0%      9.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 0%      123.0 ± 0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             53.00 ± 4%      52.50 ± 3%       ~ (p=0.383 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.727 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      203.0 ± 0%       ~ (p=0.567 n=6)
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                -0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.506M ± 1%       1.504M ± 1%       ~ (p=0.485 n=6)
ZstdEncodeDecodeLowEntropyLong        104.5k ± 2%       104.2k ± 2%       ~ (p=0.937 n=6)
ZstdEncodeDecodeHighEntropyLong       67.52k ± 2%       67.74k ± 1%       ~ (p=0.699 n=6)
geomean                               219.9k            219.8k       -0.04%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    36.87Ki ± 4%   36.76Ki ± 5%       ~ (p=0.697 n=6)
ZstdEncodeDecodeHighEntropyLong   36.64Ki ± 1%   36.59Ki ± 1%       ~ (p=0.390 n=6)
geomean                           61.03Ki        60.94Ki       -0.14%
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
Crc64/64KB             853.3k ± 0%       853.3k ± 0%       ~ (p=1.000 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.372 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.983 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.589 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.699 n=6)
geomean                70.46k            70.46k       +0.00%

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
EncodeSmall              1.034k ± 0%       1.035k ± 2%       ~ (p=0.485 n=6)
EncodeRecord             1.300k ± 7%       1.299k ± 6%       ~ (p=0.937 n=6)
AppendEncodeSmall         865.0 ± 0%        864.9 ± 0%       ~ (p=0.909 n=6)
AppendEncodeRecord       1.106k ± 0%       1.105k ± 0%       ~ (p=0.372 n=6)
geomean                  1.065k            1.065k       -0.02%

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
