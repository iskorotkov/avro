## Benchmark report

**Changes over 3%: 4 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroReadNext` | instructions/op | +16.73% |
| `SkipUnionRecordDecode` | instructions/op | +5.73% |
| `SkipRecursiveUnionDecode` | instructions/op | +13.48% |
| `SchemaParse` | instructions/op | +7.59% |

`ddf0165` (base) vs `cc14cb0` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │                head.txt                │
                                       │ instructions/op │ instructions/op  vs base               │
ArrayEncode_Int32_1B/n=10                    1.693k ± 2%       1.670k ± 1%        ~ (p=0.132 n=6)
ArrayEncode_Int32_1B/n=100                   3.272k ± 1%       3.278k ± 0%        ~ (p=0.818 n=6)
ArrayEncode_Int32_1B/n=1000                  21.90k ± 0%       21.90k ± 0%        ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=10                    1.729k ± 2%       1.729k ± 1%        ~ (p=0.621 n=6)
ArrayEncode_Int32_2B/n=100                   3.920k ± 0%       3.919k ± 0%        ~ (p=0.732 n=6)
ArrayEncode_Int32_2B/n=1000                  28.36k ± 1%       28.40k ± 1%        ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=10                  2.050k ± 1%       2.053k ± 1%        ~ (p=0.240 n=6)
ArrayEncode_Int32_Wide/n=100                 7.033k ± 0%       7.041k ± 0%        ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=1000                59.43k ± 0%       59.44k ± 0%        ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=10                    1.703k ± 1%       1.687k ± 2%        ~ (p=0.093 n=6)
ArrayEncode_Int64_1B/n=100                   3.260k ± 0%       3.267k ± 0%        ~ (p=0.065 n=6)
ArrayEncode_Int64_1B/n=1000                  21.88k ± 0%       21.88k ± 0%        ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=10                    1.730k ± 2%       1.725k ± 1%        ~ (p=0.310 n=6)
ArrayEncode_Int64_2B/n=100                   3.919k ± 0%       3.922k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=1000                  28.34k ± 0%       28.35k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=10                  2.499k ± 1%       2.493k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=100                 11.25k ± 0%       11.23k ± 1%        ~ (p=0.223 n=6)
ArrayEncode_Int64_Wide/n=1000                101.3k ± 0%       100.9k ± 0%        ~ (p=0.065 n=6)
ArrayDecode_Int32_1B/n=10                    3.099k ± 3%       3.104k ± 3%        ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=100                   5.521k ± 0%       5.517k ± 1%        ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=1000                  35.21k ± 0%       35.19k ± 0%        ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=10                    3.176k ± 1%       3.174k ± 1%        ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=100                   8.530k ± 0%       8.532k ± 0%        ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=1000                  71.07k ± 1%       71.08k ± 1%        ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=10                  3.465k ± 1%       3.485k ± 1%        ~ (p=0.240 n=6)
ArrayDecode_Int32_Wide/n=100                 12.12k ± 0%       12.12k ± 0%        ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=1000                111.5k ± 1%       111.5k ± 1%        ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=10                    2.923k ± 1%       2.913k ± 1%        ~ (p=0.240 n=6)
ArrayDecode_Int64_1B/n=100                   5.515k ± 0%       5.515k ± 0%        ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=1000                  34.66k ± 1%       34.67k ± 0%        ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=10                    3.336k ± 1%       3.343k ± 1%        ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=100                   8.702k ± 1%       8.682k ± 1%        ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=1000                  73.40k ± 1%       73.38k ± 0%        ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10                  4.299k ± 1%       4.289k ± 1%        ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=100                 20.62k ± 0%       20.66k ± 0%        ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=1000                196.5k ± 0%       196.4k ± 0%        ~ (p=0.132 n=6)
ArrayDecode_Float32/n=10                     2.644k ± 1%       2.636k ± 1%        ~ (p=0.240 n=6)
ArrayDecode_Float32/n=100                    4.469k ± 1%       4.469k ± 1%        ~ (p=1.000 n=6)
ArrayDecode_Float32/n=1000                   26.41k ± 0%       26.36k ± 1%        ~ (p=0.093 n=6)
ArrayDecode_Float64/n=10                     2.764k ± 1%       2.747k ± 2%        ~ (p=0.394 n=6)
ArrayDecode_Float64/n=100                    4.826k ± 1%       4.813k ± 1%        ~ (p=0.699 n=6)
ArrayDecode_Float64/n=1000                   29.09k ± 1%       28.99k ± 1%        ~ (p=0.394 n=6)
ArrayDecode_Bool/n=10                        2.919k ± 1%       2.930k ± 1%        ~ (p=0.669 n=6)
ArrayDecode_Bool/n=100                       6.810k ± 1%       6.832k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_Bool/n=1000                      48.90k ± 0%       48.89k ± 1%        ~ (p=0.485 n=6)
ArrayDecode_String/n=10                      4.629k ± 2%       4.625k ± 1%        ~ (p=0.937 n=6)
ArrayDecode_String/n=100                     20.11k ± 0%       20.09k ± 1%        ~ (p=0.818 n=6)
ArrayDecode_String/n=1000                    183.3k ± 1%       182.9k ± 0%        ~ (p=0.589 n=6)
UnionMapEncode/long                          3.100k ± 5%       3.055k ± 5%        ~ (p=0.240 n=6)
UnionMapEncode/string                        2.753k ± 7%       2.654k ± 8%        ~ (p=0.818 n=6)
TypeConvertersDecode/hit                      573.2 ± 1%        573.6 ± 2%        ~ (p=0.732 n=6)
TypeConvertersDecode/miss                     428.6 ± 0%        428.9 ± 0%        ~ (p=0.139 n=6)
GenericDecodeWithConverter                   5.097k ± 1%       5.072k ± 2%        ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr             2.771k ± 1%       2.781k ± 3%        ~ (p=0.093 n=6)
NullableUnionConverterDecode/slice           2.700k ± 1%       2.714k ± 1%        ~ (p=0.026 n=6)
EmbeddedValDecode                            1.352k ± 1%       1.338k ± 2%        ~ (p=0.394 n=6)
EmbeddedPtrDecode                            1.349k ± 2%       1.349k ± 2%        ~ (p=0.589 n=6)
EmbeddedValEncode                            1.260k ± 2%       1.256k ± 6%        ~ (p=0.589 n=6)
EmbeddedPtrEncode                            1.246k ± 1%       1.257k ± 2%        ~ (p=0.905 n=6)
EnumArrayTextMarshalerEncode/10              5.080k ± 4%       5.124k ± 2%        ~ (p=0.180 n=6)
EnumArrayTextMarshalerEncode/100             36.91k ± 0%       36.98k ± 1%        ~ (p=0.180 n=6)
EnumArrayTextMarshalerEncode/1000            358.3k ± 0%       358.5k ± 0%        ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=0                 1.208k ± 6%       1.183k ± 6%        ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=2                 1.232k ± 5%       1.238k ± 9%        ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=0               1.153k ± 7%       1.142k ± 2%        ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=99              5.414k ± 2%       5.405k ± 0%        ~ (p=0.485 n=6)
MapTextUnmarshalerDecode/10                  20.05k ± 2%       19.92k ± 2%        ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/100                 173.4k ± 4%       172.1k ± 4%        ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000                2.166M ± 5%       2.094M ± 4%        ~ (p=0.589 n=6)
MapTextMarshalerEncode/10                    9.331k ± 2%       9.311k ± 3%        ~ (p=0.394 n=6)
MapTextMarshalerEncode/100                   69.12k ± 0%       69.11k ± 1%        ~ (p=0.937 n=6)
MapTextMarshalerEncode/1000                  756.3k ± 0%       757.1k ± 1%        ~ (p=0.589 n=6)
MapTimeKeyEncode/10                          12.00k ± 3%       12.03k ± 3%        ~ (p=0.589 n=6)
MapTimeKeyEncode/100                         94.76k ± 0%       94.80k ± 0%        ~ (p=0.937 n=6)
MapTimeKeyEncode/1000                        945.2k ± 0%       946.0k ± 0%        ~ (p=0.818 n=6)
SuperheroDecode                              3.964k ± 1%       3.944k ± 1%        ~ (p=0.240 n=6)
SuperheroEncode                              3.281k ± 1%       3.247k ± 1%        ~ (p=0.015 n=6)
PartialSuperheroDecode                       1.719k ± 2%       1.705k ± 2%        ~ (p=0.515 n=6)
SuperheroGenericDecode                       41.46k ± 1%       41.30k ± 1%        ~ (p=0.589 n=6)
SuperheroReadNext                            15.47k ± 5%       18.06k ± 1%  +16.73% (p=0.002 n=6)
SuperheroGenericEncode                       30.62k ± 1%       30.63k ± 2%        ~ (p=0.699 n=6)
SuperheroWriteFlush                          2.854k ± 1%       2.832k ± 1%        ~ (p=0.394 n=6)
MapDecode/n=10                               42.01k ± 1%       41.99k ± 1%        ~ (p=0.937 n=6)
MapDecode/n=50                               182.6k ± 1%       182.1k ± 1%        ~ (p=0.818 n=6)
MapDecode/n=200                              810.7k ± 0%       812.5k ± 1%        ~ (p=0.485 n=6)
MapGenericDecode/n=10                        126.2k ± 2%       125.8k ± 2%        ~ (p=1.000 n=6)
MapGenericDecode/n=50                        571.0k ± 1%       570.9k ± 1%        ~ (p=0.818 n=6)
MapGenericDecode/n=200                       2.353M ± 1%       2.360M ± 1%        ~ (p=0.180 n=6)
DecodeSlabSize/128                           70.06k ± 1%       69.99k ± 0%        ~ (p=0.310 n=6)
DecodeSlabSize/512                           65.71k ± 0%       65.72k ± 0%        ~ (p=0.699 n=6)
DecodeSlabSize/1024                          65.10k ± 0%       65.48k ± 1%        ~ (p=0.394 n=6)
DecodeSlabSize/4096                          64.83k ± 1%       64.82k ± 0%        ~ (p=0.937 n=6)
EncodeWriteBufSize/128                       49.89k ± 0%       49.88k ± 0%        ~ (p=0.699 n=6)
EncodeWriteBufSize/512                       49.50k ± 0%       49.52k ± 0%        ~ (p=0.132 n=6)
EncodeWriteBufSize/1024                      49.49k ± 0%       49.48k ± 0%        ~ (p=0.310 n=6)
EncodeWriteBufSize/4096                      49.45k ± 0%       49.45k ± 0%        ~ (p=0.394 n=6)
DecodeReadBufSize/128                        77.95k ± 1%       77.71k ± 1%        ~ (p=0.589 n=6)
DecodeReadBufSize/512                        69.69k ± 0%       69.64k ± 1%        ~ (p=0.310 n=6)
DecodeReadBufSize/1024                       68.13k ± 0%       68.17k ± 1%        ~ (p=0.485 n=6)
DecodeReadBufSize/4096                       68.09k ± 1%       68.12k ± 1%        ~ (p=0.937 n=6)
NullableUnionPtrDecode                        979.5 ± 1%        991.6 ± 2%        ~ (p=0.294 n=6)
NullableUnionSliceDecode                     1.132k ± 3%       1.110k ± 4%        ~ (p=0.818 n=6)
SkipUnionRecordDecode                        1.640k ± 1%       1.734k ± 1%   +5.73% (p=0.002 n=6)
SkipRecursiveUnionDecode                     5.217k ± 0%       5.920k ± 0%  +13.48% (p=0.002 n=6)
RecursiveRecordDecode                        75.12k ± 1%       75.21k ± 2%        ~ (p=0.937 n=6)
RecursiveArrayDecode                         243.9k ± 0%       243.9k ± 1%        ~ (p=1.000 n=6)
ResolvedRecordDecode                         1.871k ± 2%       1.869k ± 1%        ~ (p=0.937 n=6)
RecursiveReadNext                            2.571M ± 6%       2.694M ± 9%        ~ (p=0.026 n=6)
LargeBlockDecode/long_array                  2.603M ± 1%       2.601M ± 0%        ~ (p=0.589 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       28.23M ± 0%        ~ (p=0.589 n=6)
LargeBlockDecode/generic_array               83.38M ± 0%       83.34M ± 0%        ~ (p=0.310 n=6)
LargeBlockDecode/map                         85.79M ± 0%       85.82M ± 0%        ~ (p=0.240 n=6)
UnionConverterEncoderBuild/2                 85.85k ± 3%       85.47k ± 2%        ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32                86.43k ± 2%       85.69k ± 3%        ~ (p=0.589 n=6)
UnionGenericDecode                           16.67k ± 1%       16.70k ± 1%        ~ (p=0.485 n=6)
UnionGenericEncode                           10.26k ± 2%       10.17k ± 2%        ~ (p=0.240 n=6)
UnionMapStructDecode                         13.38k ± 2%       13.41k ± 1%        ~ (p=0.818 n=6)
UnionResolvedStructDecode/registered         3.891k ± 1%       3.856k ± 1%        ~ (p=0.394 n=6)
UnionResolvedStructDecode/unregistered       12.65k ± 1%       12.65k ± 1%        ~ (p=0.937 n=6)
CodecBuildDisableCaching                     51.05k ± 3%       51.61k ± 3%        ~ (p=0.394 n=6)
SchemaParse                                  540.6k ± 3%       581.6k ± 1%   +7.59% (p=0.002 n=6)
geomean                                      19.77k            19.81k        +0.21%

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
ArrayDecode_Int32_1B/n=1000                841.0 ±  0%       840.0 ±  0%       ~ (p=0.045 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                867.0 ±  0%       867.5 ±  0%       ~ (p=0.232 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              886.5 ±  0%       886.0 ±  0%       ~ (p=0.076 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                872.0 ±  0%       872.0 ±  0%       ~ (p=0.974 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                931.0 ±  1%       931.5 ±  0%       ~ (p=0.965 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.039Ki ±  0%     1.038Ki ±  1%       ~ (p=0.472 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 838.0 ±  0%       837.5 ±  0%       ~ (p=0.913 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 872.0 ±  0%       873.0 ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    822.0 ±  0%       822.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.712Ki ±  0%     9.700Ki ±  0%       ~ (p=0.545 n=6)
UnionMapEncode/long                        2.000 ± 50%       2.000 ± 50%       ~ (p=1.000 n=6)
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=0.455 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  5%       73.00 ±  0%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.372Ki ±  0%     4.372Ki ±  1%       ~ (p=0.545 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                647.0 ±  0%       648.0 ±  0%       ~ (p=0.396 n=6)
MapTextUnmarshalerDecode/100             4.883Ki ±  0%     4.885Ki ±  0%       ~ (p=0.900 n=6)
MapTextUnmarshalerDecode/1000            96.74Ki ±  0%     96.76Ki ±  0%       ~ (p=0.470 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.82Ki ±  1%     15.82Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       441.5 ±  0%       ~ (p=0.545 n=6)
MapTimeKeyEncode/100                     2.516Ki ±  0%     2.516Ki ±  0%       ~ (p=0.870 n=6)
MapTimeKeyEncode/1000                    32.76Ki ±  2%     32.76Ki ±  0%       ~ (p=1.000 n=6)
SuperheroDecode                            52.00 ±  0%       52.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.017Ki ±  0%     2.015Ki ±  0%       ~ (p=0.506 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.626Ki ±  0%       ~ (p=0.242 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.743Ki ±  0%     2.742Ki ±  0%       ~ (p=1.000 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.708 n=6)
MapDecode/n=200                          54.66Ki ±  0%     54.66Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.778Ki ±  0%     7.776Ki ±  0%       ~ (p=0.565 n=6)
MapGenericDecode/n=50                    34.11Ki ±  0%     34.12Ki ±  0%       ~ (p=0.762 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.189Ki ±  0%     3.190Ki ±  0%       ~ (p=0.632 n=6)
DecodeSlabSize/512                       2.689Ki ±  0%     2.688Ki ±  0%       ~ (p=0.935 n=6)
DecodeSlabSize/1024                      2.623Ki ±  0%     2.624Ki ±  0%       ~ (p=0.366 n=6)
DecodeSlabSize/4096                      2.626Ki ±  0%     2.634Ki ±  1%       ~ (p=1.000 n=6)
EncodeWriteBufSize/128                     76.50 ±  3%       78.00 ±  4%       ~ (p=0.184 n=6)
EncodeWriteBufSize/512                     61.00 ±  2%       62.00 ±  2%       ~ (p=0.177 n=6)
EncodeWriteBufSize/1024                    58.00 ±  0%       58.00 ±  2%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096                    15.00 ±  0%       15.00 ±  7%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.142Ki ±  0%     4.143Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/512                    3.973Ki ±  0%     3.972Ki ±  0%       ~ (p=0.957 n=6)
DecodeReadBufSize/1024                   4.376Ki ±  0%     4.377Ki ±  0%       ~ (p=0.675 n=6)
DecodeReadBufSize/4096                   7.346Ki ±  0%     7.346Ki ±  0%       ~ (p=0.736 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ± 50%       3.000 ± 33%       ~ (p=0.567 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.44Ki ±  0%       ~ (p=0.563 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ±  0%       ~ (p=0.455 n=6)
RecursiveReadNext                        721.5Ki ±  0%     721.6Ki ±  0%       ~ (p=0.394 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.333 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.727 n=6)
UnionConverterEncoderBuild/2             8.043Ki ±  1%     8.066Ki ±  1%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32            8.181Ki ±  1%     8.192Ki ±  1%       ~ (p=0.937 n=6)
UnionGenericDecode                       1.254Ki ±  0%     1.253Ki ±  0%       ~ (p=0.675 n=6)
UnionGenericEncode                         26.00 ±  4%       25.50 ±  2%       ~ (p=1.000 n=6)
UnionMapStructDecode                       917.0 ±  0%       917.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     900.0 ±  0%       900.0 ±  0%       ~ (p=0.273 n=6)
CodecBuildDisableCaching                 3.781Ki ±  0%     3.781Ki ±  0%       ~ (p=0.333 n=6)
SchemaParse                              39.93Ki ±  0%     39.93Ki ±  0%       ~ (p=0.561 n=6)
geomean                                                ²                  +0.35%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │    base.txt    │               head.txt               │
                                       │   allocs/op    │  allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ±  0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ±  0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ±  0%      27.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ±  0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ±  0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ±  0%      102.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ±  0%     1.002k ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ±  0%      36.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ±  0%      306.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ±  0%     3.020k ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ±  0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ±  0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ±  0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ±  0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ±  0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ±  0%      56.00 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ±  0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ±  0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ±  0%      177.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ±  0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ±  0%     3.040k ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                        26.00 ±  0%      26.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ±  0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ±  0%      29.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ±  0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    9.000 ± 11%      9.000 ±  0%       ~ (p=0.455 n=6)
DecodeReadBufSize/4096                    8.000 ± 12%      8.000 ± 12%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ±  0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ±  0%      123.0 ±  0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ±  0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.00 ±  4%      53.50 ±  5%       ~ (p=0.333 n=6)
LargeBlockDecode/generic_array           100.0k ±  0%     100.0k ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ±  0%     100.8k ±  0%       ~ (p=0.727 n=6)
UnionConverterEncoderBuild/2              201.5 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionGenericDecode                        24.00 ±  0%      24.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ±  0%      19.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ±  0%      17.00 ±  0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ±  0%      70.00 ±  0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ±  0%      738.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                               ²                 +0.03%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.505M ± 1%       1.505M ± 1%       ~ (p=0.699 n=6)
ZstdEncodeDecodeLowEntropyLong        103.6k ± 2%       103.7k ± 2%       ~ (p=0.818 n=6)
ZstdEncodeDecodeHighEntropyLong       68.16k ± 2%       67.59k ± 2%       ~ (p=0.394 n=6)
geomean                               219.9k            219.3k       -0.25%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     141.8Ki ± 19%   141.8Ki ± 19%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    34.72Ki ±  6%   34.25Ki ±  2%       ~ (p=0.372 n=6)
ZstdEncodeDecodeHighEntropyLong   35.85Ki ±  2%   35.53Ki ±  5%       ~ (p=0.258 n=6)
geomean                           56.09Ki         55.66Ki        -0.76%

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
Crc64/64KB             853.0k ± 0%       853.2k ± 0%       ~ (p=0.180 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.937 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.621 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.394 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.485 n=6)
geomean                70.45k            70.46k       +0.00%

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
EncodeSmall              1.031k ± 1%       1.031k ± 2%       ~ (p=0.937 n=6)
EncodeRecord             1.292k ± 1%       1.292k ± 3%       ~ (p=0.818 n=6)
AppendEncodeSmall         863.7 ± 0%        862.8 ± 3%       ~ (p=0.258 n=6)
AppendEncodeRecord       1.106k ± 0%       1.106k ± 2%       ~ (p=0.662 n=6)
geomean                  1.062k            1.062k       -0.04%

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
