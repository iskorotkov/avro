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
ArrayEncode_Int32_1B/n=10                   1.660k ±  2%       1.670k ± 3%       ~ (p=0.240 n=6)
ArrayEncode_Int32_1B/n=100                  3.270k ±  0%       3.276k ± 0%       ~ (p=0.420 n=6)
ArrayEncode_Int32_1B/n=1000                 21.93k ±  0%       21.91k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=10                   1.725k ±  2%       1.750k ± 1%       ~ (p=0.143 n=6)
ArrayEncode_Int32_2B/n=100                  3.926k ±  0%       3.932k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=1000                 28.38k ±  0%       28.36k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                 2.064k ±  1%       2.051k ± 1%       ~ (p=0.065 n=6)
ArrayEncode_Int32_Wide/n=100                7.058k ±  0%       7.040k ± 0%       ~ (p=0.065 n=6)
ArrayEncode_Int32_Wide/n=1000               59.37k ±  0%       59.52k ± 0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_1B/n=10                   1.688k ±  2%       1.692k ± 4%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=100                  3.265k ±  0%       3.268k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=1000                 21.90k ±  0%       21.91k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=10                   1.733k ±  1%       1.738k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=100                  3.926k ±  0%       3.922k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=1000                 28.36k ±  0%       28.35k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=10                 2.493k ±  1%       2.492k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=100                11.25k ±  0%       11.24k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=1000               101.1k ±  0%       101.4k ± 0%       ~ (p=0.041 n=6)
ArrayDecode_Int32_1B/n=10                   3.119k ±  2%       3.106k ± 4%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=100                  5.507k ±  1%       5.539k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=1000                 35.29k ±  0%       35.23k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=10                   3.185k ±  1%       3.177k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=100                  8.555k ±  1%       8.527k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=1000                 71.02k ±  0%       71.07k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_Int32_Wide/n=10                 3.464k ±  1%       3.461k ± 2%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=100                12.12k ±  1%       12.10k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  1%       111.5k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=10                   2.923k ±  1%       2.916k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=100                  5.527k ±  1%       5.505k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=1000                 34.62k ±  1%       34.64k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=10                   3.353k ±  2%       3.342k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=100                  8.727k ±  1%       8.722k ± 1%       ~ (p=0.981 n=6)
ArrayDecode_Int64_2B/n=1000                 73.39k ±  0%       73.37k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10                 4.301k ±  1%       4.299k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=100                20.64k ±  0%       20.64k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=1000               196.6k ±  0%       196.5k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10                    2.649k ±  0%       2.651k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                   4.465k ±  1%       4.472k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=1000                  26.38k ±  1%       26.28k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=10                    2.782k ±  1%       2.749k ± 2%       ~ (p=0.015 n=6)
ArrayDecode_Float64/n=100                   4.819k ±  1%       4.795k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=1000                  29.06k ±  0%       29.02k ± 1%       ~ (p=0.093 n=6)
ArrayDecode_Bool/n=10                       2.943k ±  1%       2.941k ± 2%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=100                      6.832k ±  0%       6.826k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=1000                     48.92k ±  1%       48.88k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=10                     4.627k ±  3%       4.621k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_String/n=100                    20.18k ±  1%       20.16k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_String/n=1000                   183.5k ±  0%       182.8k ± 1%       ~ (p=0.310 n=6)
UnionMapEncode/long                         3.048k ±  4%       3.175k ± 3%       ~ (p=0.015 n=6)
UnionMapEncode/string                       2.673k ±  4%       2.679k ± 4%       ~ (p=1.000 n=6)
TypeConvertersDecode/hit                     571.8 ±  1%        571.0 ± 2%       ~ (p=0.589 n=6)
TypeConvertersDecode/miss                    428.9 ± 15%        428.9 ± 0%       ~ (p=0.491 n=6)
GenericDecodeWithConverter                  5.096k ±  1%       5.114k ± 1%       ~ (p=0.589 n=6)
NullableUnionConverterDecode/ptr            2.772k ±  1%       2.779k ± 1%       ~ (p=0.589 n=6)
NullableUnionConverterDecode/slice          2.713k ±  1%       2.713k ± 0%       ~ (p=0.589 n=6)
EmbeddedValDecode                           1.339k ±  4%       1.338k ± 2%       ~ (p=0.619 n=6)
EmbeddedPtrDecode                           1.351k ±  1%       1.371k ± 2%       ~ (p=0.310 n=6)
EmbeddedValEncode                           1.245k ± 11%       1.245k ± 2%       ~ (p=0.851 n=6)
EmbeddedPtrEncode                           1.237k ±  4%       1.237k ± 2%       ~ (p=0.894 n=6)
EnumArrayTextMarshalerEncode/10             5.121k ±  8%       5.123k ± 1%       ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/100            36.95k ±  0%       36.93k ± 0%       ~ (p=0.394 n=6)
EnumArrayTextMarshalerEncode/1000           358.7k ±  0%       358.5k ± 0%       ~ (p=0.180 n=6)
EnumEncode/symbols=3/index=0                1.197k ±  4%       1.157k ± 7%       ~ (p=0.240 n=6)
EnumEncode/symbols=3/index=2                1.256k ±  4%       1.232k ± 7%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=0              1.153k ±  8%       1.157k ± 7%       ~ (p=0.974 n=6)
EnumEncode/symbols=100/index=99             5.429k ±  2%       5.423k ± 2%       ~ (p=0.621 n=6)
MapTextUnmarshalerDecode/10                 19.81k ±  3%       19.79k ± 1%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100                173.8k ±  4%       174.8k ± 1%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/1000               2.156M ±  3%       2.164M ± 3%       ~ (p=0.310 n=6)
MapTextMarshalerEncode/10                   9.349k ±  2%       9.359k ± 2%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/100                  69.14k ±  0%       69.10k ± 0%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/1000                 757.5k ±  1%       757.3k ± 1%       ~ (p=0.937 n=6)
MapTimeKeyEncode/10                         11.99k ±  2%       12.02k ± 0%       ~ (p=0.310 n=6)
MapTimeKeyEncode/100                        94.84k ±  1%       94.78k ± 0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                       947.4k ±  0%       946.4k ± 0%       ~ (p=0.699 n=6)
SuperheroDecode                             3.992k ±  1%       3.975k ± 1%       ~ (p=0.180 n=6)
SuperheroEncode                             3.264k ±  1%       3.272k ± 0%       ~ (p=0.180 n=6)
PartialSuperheroDecode                      1.720k ±  1%       1.710k ± 1%       ~ (p=0.310 n=6)
SuperheroGenericDecode                      41.89k ±  1%       41.43k ± 2%       ~ (p=0.026 n=6)
SuperheroReadNext                           15.45k ±  7%       15.57k ± 2%       ~ (p=0.818 n=6)
SuperheroGenericEncode                      30.73k ±  2%       30.45k ± 2%       ~ (p=0.394 n=6)
SuperheroWriteFlush                         2.847k ±  1%       2.854k ± 0%       ~ (p=0.485 n=6)
MapDecode/n=10                              42.09k ±  1%       42.10k ± 2%       ~ (p=0.699 n=6)
MapDecode/n=50                              181.5k ±  0%       182.1k ± 1%       ~ (p=0.180 n=6)
MapDecode/n=200                             810.0k ±  1%       814.3k ± 1%       ~ (p=0.310 n=6)
MapGenericDecode/n=10                       126.8k ±  0%       126.6k ± 1%       ~ (p=0.818 n=6)
MapGenericDecode/n=50                       571.0k ±  1%       572.7k ± 2%       ~ (p=0.818 n=6)
MapGenericDecode/n=200                      2.349M ±  2%       2.352M ± 1%       ~ (p=0.589 n=6)
DecodeSlabSize/128                          70.49k ±  1%       70.42k ± 1%       ~ (p=0.589 n=6)
DecodeSlabSize/512                          65.86k ±  1%       65.81k ± 0%       ~ (p=0.937 n=6)
DecodeSlabSize/1024                         65.29k ±  1%       65.13k ± 0%       ~ (p=0.394 n=6)
DecodeSlabSize/4096                         65.08k ±  1%       65.18k ± 0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/128                      49.99k ±  0%       49.96k ± 0%       ~ (p=0.240 n=6)
EncodeWriteBufSize/512                      49.57k ±  0%       49.58k ± 0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/1024                     49.57k ±  0%       49.58k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/4096                     49.54k ±  0%       49.52k ± 0%       ~ (p=0.240 n=6)
DecodeReadBufSize/128                       77.86k ±  1%       77.97k ± 0%       ~ (p=0.589 n=6)
DecodeReadBufSize/512                       69.66k ±  0%       69.71k ± 1%       ~ (p=0.394 n=6)
DecodeReadBufSize/1024                      68.44k ±  0%       68.46k ± 1%       ~ (p=0.485 n=6)
DecodeReadBufSize/4096                      68.21k ±  1%       68.24k ± 0%       ~ (p=0.937 n=6)
NullableUnionPtrDecode                       992.2 ±  3%        991.5 ± 2%       ~ (p=0.673 n=6)
NullableUnionSliceDecode                    1.131k ±  3%       1.119k ± 3%       ~ (p=0.937 n=6)
SkipUnionRecordDecode                       1.631k ±  1%       1.641k ± 1%  +0.63% (p=0.006 n=6)
SkipRecursiveUnionDecode                    5.222k ±  1%       5.217k ± 0%       ~ (p=0.589 n=6)
RecursiveRecordDecode                       75.63k ±  2%       75.34k ± 1%       ~ (p=0.589 n=6)
RecursiveArrayDecode                        245.9k ±  1%       243.8k ± 1%       ~ (p=0.240 n=6)
ResolvedRecordDecode                        1.884k ±  1%       1.883k ± 2%       ~ (p=0.777 n=6)
RecursiveReadNext                           2.514M ±  4%       2.466M ± 6%       ~ (p=0.394 n=6)
LargeBlockDecode/long_array                 2.599M ±  0%       2.600M ± 1%       ~ (p=0.937 n=6)
LargeBlockDecode/record_array               28.23M ±  0%       28.23M ± 0%       ~ (p=0.818 n=6)
LargeBlockDecode/generic_array              83.32M ±  0%       83.33M ± 0%       ~ (p=0.589 n=6)
LargeBlockDecode/map                        85.75M ±  0%       85.69M ± 0%       ~ (p=0.310 n=6)
UnionConverterEncoderBuild/2                85.25k ±  1%       85.13k ± 1%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32               88.97k ±  1%       88.56k ± 1%       ~ (p=0.132 n=6)
UnionGenericDecode                          16.84k ±  2%       16.91k ± 1%       ~ (p=0.394 n=6)
UnionGenericEncode                          10.20k ±  1%       10.27k ± 1%       ~ (p=0.394 n=6)
UnionMapStructDecode                        13.54k ±  2%       13.56k ± 1%       ~ (p=0.818 n=6)
UnionResolvedStructDecode/registered        3.912k ±  1%       3.933k ± 1%       ~ (p=0.180 n=6)
UnionResolvedStructDecode/unregistered      12.78k ±  1%       12.73k ± 1%       ~ (p=0.937 n=6)
CodecBuildDisableCaching                    51.16k ±  2%       51.00k ± 2%       ~ (p=0.937 n=6)
SchemaParse                                 543.4k ±  1%       542.4k ± 3%       ~ (p=0.589 n=6)
geomean                                     19.79k             19.78k       -0.04%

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
ArrayDecode_Int32_1B/n=1000                844.5 ±  0%       845.0 ±  0%       ~ (p=0.892 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                876.0 ±  0%       876.0 ±  0%       ~ (p=0.636 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              899.0 ±  0%       899.5 ±  0%       ~ (p=0.565 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                881.5 ±  0%       882.5 ±  0%       ~ (p=0.411 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                950.0 ±  0%       947.5 ±  4%       ~ (p=0.188 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.082Ki ±  6%     1.079Ki ±  5%       ~ (p=0.297 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 842.0 ±  0%       841.5 ±  0%       ~ (p=0.420 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 884.0 ±  0%       882.0 ±  0%       ~ (p=0.102 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  0%       823.5 ±  0%       ~ (p=0.364 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.827Ki ±  0%     9.811Ki ±  2%       ~ (p=0.216 n=6)
UnionMapEncode/long                        3.000 ± 33%       3.000 ± 33%       ~ (p=1.000 n=6)
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.387Ki ±  0%     4.387Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                647.0 ±  0%       646.5 ±  0%       ~ (p=0.167 n=6)
MapTextUnmarshalerDecode/100             4.894Ki ±  0%     4.894Ki ±  0%       ~ (p=0.554 n=6)
MapTextUnmarshalerDecode/1000            96.74Ki ±  0%     96.80Ki ±  0%       ~ (p=0.013 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.97Ki ±  0%     15.97Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.526Ki ±  0%     2.525Ki ±  0%       ~ (p=0.361 n=6)
MapTimeKeyEncode/1000                    34.47Ki ±  7%     34.47Ki ±  0%       ~ (p=1.000 n=6)
SuperheroDecode                            53.00 ±  2%       52.00 ±  6%       ~ (p=0.242 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.022Ki ±  0%     2.021Ki ±  0%       ~ (p=0.857 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.625Ki ±  0%       ~ (p=0.080 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±  0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.744Ki ±  0%     2.746Ki ±  0%       ~ (p=0.426 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=1.000 n=6)
MapDecode/n=200                          54.61Ki ±  0%     54.61Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.782Ki ±  0%     7.778Ki ±  0%       ~ (p=0.615 n=6)
MapGenericDecode/n=50                    34.15Ki ±  0%     34.15Ki ±  0%       ~ (p=0.628 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.201Ki ±  0%     3.201Ki ±  0%       ~ (p=0.511 n=6)
DecodeSlabSize/512                       2.699Ki ±  0%     2.697Ki ±  0%       ~ (p=0.247 n=6)
DecodeSlabSize/1024                      2.631Ki ±  0%     2.631Ki ±  0%       ~ (p=0.667 n=6)
DecodeSlabSize/4096                      2.633Ki ±  0%     2.632Ki ±  1%       ~ (p=0.719 n=6)
EncodeWriteBufSize/128                     89.00 ±  2%       88.00 ±  3%       ~ (p=0.149 n=6)
EncodeWriteBufSize/512                     71.50 ±  3%       71.50 ± 19%       ~ (p=0.981 n=6)
EncodeWriteBufSize/1024                    67.00 ±  4%       68.00 ±  4%       ~ (p=0.959 n=6)
EncodeWriteBufSize/4096                    18.00 ±  6%       17.50 ± 37%       ~ (p=0.394 n=6)
DecodeReadBufSize/128                    4.154Ki ±  0%     4.153Ki ±  0%       ~ (p=0.297 n=6)
DecodeReadBufSize/512                    3.982Ki ±  0%     3.981Ki ±  0%       ~ (p=0.216 n=6)
DecodeReadBufSize/1024                   4.388Ki ±  0%     4.386Ki ±  0%       ~ (p=0.045 n=6)
DecodeReadBufSize/4096                   7.357Ki ±  0%     7.356Ki ±  0%       ~ (p=0.097 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.500 ± 20%       3.000 ± 33%       ~ (p=0.545 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.44Ki ±  0%       ~ (p=0.481 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ±  0%       ~ (p=0.455 n=6)
RecursiveReadNext                        721.5Ki ±  0%     721.6Ki ±  0%       ~ (p=0.697 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.292 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.123 n=6)
UnionConverterEncoderBuild/2             8.071Ki ±  0%     8.042Ki ±  1%       ~ (p=0.240 n=6)
UnionConverterEncoderBuild/32            8.216Ki ±  1%     8.220Ki ±  0%       ~ (p=0.485 n=6)
UnionGenericDecode                       1.255Ki ±  0%     1.255Ki ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       919.0 ±  0%       918.0 ±  0%       ~ (p=0.045 n=6)
UnionResolvedStructDecode/registered       113.5 ±  0%       114.0 ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     900.5 ±  0%       900.0 ±  0%       ~ (p=0.545 n=6)
CodecBuildDisableCaching                 3.784Ki ±  0%     3.784Ki ±  0%       ~ (p=0.989 n=6)
SchemaParse                              39.93Ki ±  0%     39.93Ki ±  0%       ~ (p=0.515 n=6)
geomean                                                ²                  +0.10%               ²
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
MapDecode/n=10                            56.00 ± 0%      56.00 ± 2%       ~ (p=1.000 n=6)
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ± 0%       ~ (p=1.000 n=6)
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
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             53.00 ± 4%      52.00 ± 2%       ~ (p=0.448 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.123 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=0.455 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                -0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.509M ± 1%       1.517M ± 1%       ~ (p=0.485 n=6)
ZstdEncodeDecodeLowEntropyLong        104.1k ± 1%       103.7k ± 1%       ~ (p=0.485 n=6)
ZstdEncodeDecodeHighEntropyLong       68.36k ± 1%       68.53k ± 1%       ~ (p=0.818 n=6)
geomean                               220.6k            220.9k       +0.14%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 16%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    34.81Ki ± 5%   34.01Ki ±  3%       ~ (p=0.084 n=6)
ZstdEncodeDecodeHighEntropyLong   36.41Ki ± 1%   36.37Ki ±  1%       ~ (p=0.504 n=6)
geomean                           59.74Ki        59.27Ki        -0.79%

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
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.818 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.974 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=1.000 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.485 n=6)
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
```

</details>

> Instruction counts don't depend on the machine's load, but can't show slower use of memory.
> To measure time, run this workflow by hand with **timing** on.
