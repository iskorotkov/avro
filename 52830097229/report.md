## Benchmark report

**Changes over 3%: 16 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroDecode` | instructions/op | +4.78% |
| `SuperheroEncode` | instructions/op | +5.98% |
| `SuperheroWriteFlush` | instructions/op | +6.94% |
| `DecodeSlabSize/128` | instructions/op | +5.77% |
| `DecodeSlabSize/512` | instructions/op | +6.21% |
| `DecodeSlabSize/1024` | instructions/op | +6.12% |
| `DecodeSlabSize/4096` | instructions/op | +6.50% |
| `EncodeWriteBufSize/128` | instructions/op | +9.22% |
| `EncodeWriteBufSize/512` | instructions/op | +9.25% |
| `EncodeWriteBufSize/1024` | instructions/op | +9.22% |
| `EncodeWriteBufSize/4096` | instructions/op | +9.25% |
| `DecodeReadBufSize/128` | instructions/op | +5.43% |
| `DecodeReadBufSize/512` | instructions/op | +5.93% |
| `DecodeReadBufSize/1024` | instructions/op | +5.89% |
| `DecodeReadBufSize/4096` | instructions/op | +5.74% |
| `LargeBlockDecode/record_array` | instructions/op | +5.67% |

`ddf0165` (base) vs `3828736` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │               head.txt                │
                                       │ instructions/op │ instructions/op  vs base              │
ArrayEncode_Int32_1B/n=10                    1.659k ± 1%       1.661k ± 1%       ~ (p=0.732 n=6)
ArrayEncode_Int32_1B/n=100                   3.271k ± 0%       3.272k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=1000                  21.86k ± 0%       21.89k ± 0%       ~ (p=0.093 n=6)
ArrayEncode_Int32_2B/n=10                    1.734k ± 1%       1.729k ± 2%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=100                   3.921k ± 0%       3.925k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=1000                  28.33k ± 0%       28.37k ± 0%       ~ (p=0.093 n=6)
ArrayEncode_Int32_Wide/n=10                  2.050k ± 1%       2.056k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=100                 7.041k ± 0%       7.034k ± 0%       ~ (p=0.732 n=6)
ArrayEncode_Int32_Wide/n=1000                59.41k ± 0%       59.43k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=10                    1.683k ± 1%       1.679k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=100                   3.270k ± 1%       3.262k ± 1%       ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=1000                  21.88k ± 0%       21.92k ± 0%       ~ (p=0.132 n=6)
ArrayEncode_Int64_2B/n=10                    1.731k ± 2%       1.725k ± 2%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=100                   3.921k ± 1%       3.920k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                  28.39k ± 0%       28.36k ± 0%       ~ (p=0.513 n=6)
ArrayEncode_Int64_Wide/n=10                  2.487k ± 1%       2.493k ± 1%       ~ (p=0.065 n=6)
ArrayEncode_Int64_Wide/n=100                 11.23k ± 0%       11.24k ± 1%       ~ (p=0.240 n=6)
ArrayEncode_Int64_Wide/n=1000                101.1k ± 0%       101.0k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=10                    3.064k ± 2%       3.042k ± 4%       ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=100                   5.518k ± 1%       5.513k ± 1%       ~ (p=0.623 n=6)
ArrayDecode_Int32_1B/n=1000                  35.15k ± 0%       35.16k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=10                    3.154k ± 1%       3.153k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=100                   8.560k ± 0%       8.553k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=1000                  70.90k ± 1%       71.00k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=10                  3.451k ± 1%       3.453k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=100                 12.12k ± 0%       12.10k ± 0%       ~ (p=0.041 n=6)
ArrayDecode_Int32_Wide/n=1000                111.1k ± 0%       111.5k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=10                    2.928k ± 1%       2.918k ± 0%       ~ (p=0.065 n=6)
ArrayDecode_Int64_1B/n=100                   5.528k ± 1%       5.541k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=1000                  34.62k ± 0%       34.65k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=10                    3.318k ± 1%       3.326k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=100                   8.715k ± 0%       8.704k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=1000                  73.23k ± 0%       73.18k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=10                  4.304k ± 0%       4.296k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                 20.62k ± 0%       20.62k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=1000                196.2k ± 0%       196.4k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=10                     2.633k ± 1%       2.637k ± 2%       ~ (p=0.485 n=6)
ArrayDecode_Float32/n=100                    4.482k ± 0%       4.480k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=1000                   26.38k ± 1%       26.43k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=10                     2.729k ± 1%       2.732k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=100                    4.821k ± 0%       4.796k ± 1%       ~ (p=0.065 n=6)
ArrayDecode_Float64/n=1000                   29.06k ± 1%       28.89k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=10                        2.896k ± 2%       2.899k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=100                       6.826k ± 0%       6.816k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_Bool/n=1000                      48.91k ± 1%       48.63k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=10                      4.641k ± 1%       4.630k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_String/n=100                     20.15k ± 1%       20.12k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_String/n=1000                    182.8k ± 0%       183.4k ± 1%       ~ (p=0.310 n=6)
UnionMapEncode/long                          2.908k ± 8%       2.969k ± 2%       ~ (p=0.485 n=6)
UnionMapEncode/string                        2.602k ± 3%       2.586k ± 1%       ~ (p=0.394 n=6)
TypeConvertersDecode/hit                      571.5 ± 1%        571.0 ± 3%       ~ (p=1.000 n=6)
TypeConvertersDecode/miss                     428.9 ± 0%        428.8 ± 0%       ~ (p=0.420 n=6)
GenericDecodeWithConverter                   5.061k ± 1%       5.084k ± 2%       ~ (p=0.065 n=6)
NullableUnionConverterDecode/ptr             2.773k ± 0%       2.772k ± 1%       ~ (p=0.937 n=6)
NullableUnionConverterDecode/slice           2.723k ± 1%       2.703k ± 2%       ~ (p=0.310 n=6)
EmbeddedValDecode                            1.335k ± 2%       1.363k ± 2%  +2.08% (p=0.002 n=6)
EmbeddedPtrDecode                            1.343k ± 0%       1.375k ± 4%  +2.41% (p=0.002 n=6)
EmbeddedValEncode                            1.241k ± 1%       1.264k ± 2%  +1.82% (p=0.002 n=6)
EmbeddedPtrEncode                            1.255k ± 2%       1.266k ± 2%  +0.90% (p=0.002 n=6)
EnumArrayTextMarshalerEncode/10              5.061k ± 2%       5.043k ± 3%       ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/100             36.86k ± 0%       36.84k ± 0%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/1000            358.5k ± 0%       357.7k ± 0%       ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=0                 1.174k ± 5%       1.162k ± 6%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=2                 1.219k ± 4%       1.216k ± 7%       ~ (p=0.721 n=6)
EnumEncode/symbols=100/index=0               1.143k ± 3%       1.156k ± 2%       ~ (p=0.394 n=6)
EnumEncode/symbols=100/index=99              5.399k ± 1%       5.400k ± 1%       ~ (p=0.619 n=6)
MapTextUnmarshalerDecode/10                  19.57k ± 2%       19.53k ± 2%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/100                 174.4k ± 1%       170.0k ± 3%       ~ (p=0.015 n=6)
MapTextUnmarshalerDecode/1000                2.164M ± 4%       2.093M ± 4%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/10                    9.263k ± 1%       9.335k ± 0%  +0.78% (p=0.002 n=6)
MapTextMarshalerEncode/100                   69.02k ± 0%       69.14k ± 0%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/1000                  756.0k ± 0%       755.0k ± 0%       ~ (p=0.310 n=6)
MapTimeKeyEncode/10                          11.99k ± 1%       11.92k ± 1%       ~ (p=0.240 n=6)
MapTimeKeyEncode/100                         94.69k ± 0%       94.57k ± 0%       ~ (p=0.589 n=6)
MapTimeKeyEncode/1000                        945.2k ± 0%       943.5k ± 0%       ~ (p=0.310 n=6)
SuperheroDecode                              3.910k ± 1%       4.097k ± 1%  +4.78% (p=0.002 n=6)
SuperheroEncode                              3.251k ± 1%       3.446k ± 1%  +5.98% (p=0.002 n=6)
PartialSuperheroDecode                       1.710k ± 1%       1.747k ± 2%  +2.17% (p=0.002 n=6)
SuperheroGenericDecode                       40.93k ± 1%       40.99k ± 2%       ~ (p=0.818 n=6)
SuperheroReadNext                            15.26k ± 2%       15.31k ± 4%       ~ (p=0.818 n=6)
SuperheroGenericEncode                       30.49k ± 1%       30.38k ± 2%       ~ (p=0.394 n=6)
SuperheroWriteFlush                          2.844k ± 1%       3.041k ± 1%  +6.94% (p=0.002 n=6)
MapDecode/n=10                               41.62k ± 1%       41.86k ± 0%       ~ (p=0.015 n=6)
MapDecode/n=50                               182.6k ± 1%       183.3k ± 1%       ~ (p=0.394 n=6)
MapDecode/n=200                              807.8k ± 1%       816.3k ± 1%       ~ (p=0.015 n=6)
MapGenericDecode/n=10                        124.6k ± 2%       124.1k ± 2%       ~ (p=0.485 n=6)
MapGenericDecode/n=50                        576.0k ± 1%       571.7k ± 1%       ~ (p=0.240 n=6)
MapGenericDecode/n=200                       2.353M ± 1%       2.349M ± 1%       ~ (p=0.699 n=6)
DecodeSlabSize/128                           69.64k ± 0%       73.66k ± 1%  +5.77% (p=0.002 n=6)
DecodeSlabSize/512                           65.60k ± 1%       69.67k ± 1%  +6.21% (p=0.002 n=6)
DecodeSlabSize/1024                          64.83k ± 0%       68.80k ± 0%  +6.12% (p=0.002 n=6)
DecodeSlabSize/4096                          64.41k ± 0%       68.60k ± 0%  +6.50% (p=0.002 n=6)
EncodeWriteBufSize/128                       49.63k ± 0%       54.21k ± 0%  +9.22% (p=0.002 n=6)
EncodeWriteBufSize/512                       49.36k ± 0%       53.93k ± 0%  +9.25% (p=0.002 n=6)
EncodeWriteBufSize/1024                      49.35k ± 0%       53.90k ± 0%  +9.22% (p=0.002 n=6)
EncodeWriteBufSize/4096                      49.33k ± 0%       53.89k ± 0%  +9.25% (p=0.002 n=6)
DecodeReadBufSize/128                        77.26k ± 0%       81.45k ± 0%  +5.43% (p=0.002 n=6)
DecodeReadBufSize/512                        69.37k ± 0%       73.48k ± 0%  +5.93% (p=0.002 n=6)
DecodeReadBufSize/1024                       68.06k ± 0%       72.07k ± 0%  +5.89% (p=0.002 n=6)
DecodeReadBufSize/4096                       67.82k ± 0%       71.71k ± 0%  +5.74% (p=0.002 n=6)
NullableUnionPtrDecode                        990.5 ± 2%        966.8 ± 2%       ~ (p=0.405 n=6)
NullableUnionSliceDecode                     1.128k ± 2%       1.117k ± 1%       ~ (p=0.848 n=6)
SkipUnionRecordDecode                        1.636k ± 2%       1.654k ± 1%       ~ (p=0.022 n=6)
SkipRecursiveUnionDecode                     5.211k ± 0%       5.216k ± 1%       ~ (p=1.000 n=6)
RecursiveRecordDecode                        75.63k ± 1%       76.91k ± 1%  +1.70% (p=0.002 n=6)
RecursiveArrayDecode                         243.4k ± 1%       249.5k ± 0%  +2.51% (p=0.002 n=6)
ResolvedRecordDecode                         1.880k ± 1%       1.915k ± 1%  +1.83% (p=0.002 n=6)
RecursiveReadNext                            2.543M ± 7%       2.527M ± 5%       ~ (p=0.818 n=6)
LargeBlockDecode/long_array                  2.596M ± 0%       2.597M ± 1%       ~ (p=0.699 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       29.83M ± 0%  +5.67% (p=0.002 n=6)
LargeBlockDecode/generic_array               83.40M ± 0%       83.38M ± 0%       ~ (p=0.485 n=6)
LargeBlockDecode/map                         85.84M ± 0%       85.65M ± 0%       ~ (p=0.180 n=6)
UnionConverterEncoderBuild/2                 85.49k ± 3%       85.71k ± 2%       ~ (p=0.589 n=6)
UnionConverterEncoderBuild/32                85.36k ± 3%       85.63k ± 2%       ~ (p=0.937 n=6)
UnionGenericDecode                           16.66k ± 1%       16.79k ± 1%       ~ (p=0.180 n=6)
UnionGenericEncode                           10.23k ± 2%       10.17k ± 3%       ~ (p=0.310 n=6)
UnionMapStructDecode                         13.55k ± 2%       13.47k ± 2%       ~ (p=0.394 n=6)
UnionResolvedStructDecode/registered         3.838k ± 0%       3.892k ± 1%  +1.40% (p=0.002 n=6)
UnionResolvedStructDecode/unregistered       12.62k ± 2%       12.58k ± 0%       ~ (p=0.132 n=6)
CodecBuildDisableCaching                     50.15k ± 3%       51.15k ± 2%       ~ (p=0.180 n=6)
SchemaParse                                  538.4k ± 1%       541.0k ± 2%       ~ (p=0.132 n=6)
geomean                                      19.69k            19.88k       +0.94%

                                       │    base.txt     │               head.txt               │
                                       │      B/op       │     B/op      vs base                │
ArrayEncode_Int32_1B/n=10                  40.00 ±  0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                 136.0 ±  0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000              1.148Ki ±  0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                  48.00 ±  0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                 232.0 ±  0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000              2.023Ki ±  0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10                72.00 ±  0%       72.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100               440.0 ±  0%       440.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000            4.023Ki ±  0%     4.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                  40.00 ±  0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                 136.0 ±  0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000              1.148Ki ±  0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                  48.00 ±  0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                 232.0 ±  0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000              2.023Ki ±  0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10                120.0 ±  0%       120.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100               920.0 ±  0%       920.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000            8.023Ki ±  0%     8.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                 808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000                831.0 ±  0%       831.0 ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                850.0 ±  2%       850.0 ± 1%       ~ (p=0.848 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              864.5 ±  1%       864.5 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                855.0 ±  0%       854.5 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                898.0 ±  2%       903.0 ± 1%       ~ (p=0.665 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              996.5 ±  3%       994.0 ± 3%       ~ (p=0.675 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 830.0 ±  0%       829.0 ± 0%       ~ (p=0.372 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 855.0 ±  1%       855.0 ± 0%       ~ (p=0.781 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    818.0 ±  0%       818.0 ± 0%       ~ (p=0.455 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.454Ki ±  1%     9.507Ki ± 1%       ~ (p=0.121 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ±  0%       414.0 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.343Ki ±  0%     4.344Ki ± 0%       ~ (p=0.762 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.0 ±  0%       645.0 ± 0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.883Ki ±  0%     4.881Ki ± 0%       ~ (p=0.794 n=6)
MapTextUnmarshalerDecode/1000            96.82Ki ±  0%     96.82Ki ± 0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.29Ki ±  1%     15.25Ki ± 0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.501Ki ±  0%     2.501Ki ± 0%       ~ (p=0.697 n=6)
MapTimeKeyEncode/1000                    30.62Ki ±  3%     30.62Ki ± 2%       ~ (p=0.727 n=6)
SuperheroDecode                            50.00 ±  0%       50.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ±  0%       113.0 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.008Ki ±  0%     2.007Ki ± 0%       ~ (p=0.232 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ± 0%       ~ (p=0.455 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.733Ki ±  0%     2.735Ki ± 0%       ~ (p=0.184 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ± 0%       ~ (p=0.506 n=6)
MapDecode/n=200                          54.66Ki ±  0%     54.62Ki ± 0%       ~ (p=0.303 n=6)
MapGenericDecode/n=10                    7.760Ki ±  0%     7.759Ki ± 0%       ~ (p=0.623 n=6)
MapGenericDecode/n=50                    34.12Ki ±  0%     34.14Ki ± 0%       ~ (p=0.524 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.4Ki ± 0%       ~ (p=0.545 n=6)
DecodeSlabSize/128                       3.170Ki ±  0%     3.172Ki ± 0%       ~ (p=0.048 n=6)
DecodeSlabSize/512                       2.672Ki ±  0%     2.672Ki ± 0%       ~ (p=0.182 n=6)
DecodeSlabSize/1024                      2.605Ki ±  0%     2.605Ki ± 0%       ~ (p=0.989 n=6)
DecodeSlabSize/4096                      2.603Ki ±  0%     2.603Ki ± 0%       ~ (p=0.790 n=6)
EncodeWriteBufSize/128                     53.00 ±  8%       54.50 ± 5%       ~ (p=0.353 n=6)
EncodeWriteBufSize/512                     43.00 ±  5%       43.00 ± 2%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024                    40.00 ±  5%       40.00 ± 2%       ~ (p=0.394 n=6)
EncodeWriteBufSize/4096                    10.00 ± 10%       11.00 ± 9%       ~ (p=0.242 n=6)
DecodeReadBufSize/128                    4.119Ki ±  0%     4.121Ki ± 0%       ~ (p=0.022 n=6)
DecodeReadBufSize/512                    3.955Ki ±  0%     3.955Ki ± 0%       ~ (p=0.232 n=6)
DecodeReadBufSize/1024                   4.359Ki ±  0%     4.360Ki ± 0%       ~ (p=0.177 n=6)
DecodeReadBufSize/4096                   7.329Ki ±  0%     7.329Ki ± 0%       ~ (p=0.740 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.42Ki ±  0%     11.42Ki ± 0%       ~ (p=0.665 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ± 0%       ~ (p=0.606 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ± 0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                     4.565Mi ±  1%     4.565Mi ± 0%       ~ (p=0.232 n=6)
UnionConverterEncoderBuild/2             8.062Ki ±  0%     8.034Ki ± 1%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/32            8.161Ki ±  1%     8.150Ki ± 1%       ~ (p=0.394 n=6)
UnionGenericDecode                       1.252Ki ±  0%     1.252Ki ± 0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       915.0 ±  0%       915.0 ± 0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       112.0 ±  1%       112.0 ± 1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     898.5 ±  0%       898.0 ± 0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.779Ki ±  0%     3.777Ki ± 0%       ~ (p=0.448 n=6)
SchemaParse                              39.95Ki ±  0%     39.93Ki ± 0%       ~ (p=0.121 n=6)
geomean                                                ²                 +0.10%               ²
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
MapTimeKeyEncode/1000                     4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ± 0%      56.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     176.0 ± 0%      176.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                        25.00 ± 0%      25.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 0%      11.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ± 0%      7.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      122.0 ± 0%      122.0 ± 0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.50 ± 5%      52.50 ± 3%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.232 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      201.0 ± 0%       ~ (p=0.080 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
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
DeflateEncode                         1.510M ± 1%       1.509M ± 0%       ~ (p=0.485 n=6)
ZstdEncodeDecodeLowEntropyLong        103.2k ± 1%       103.3k ± 2%       ~ (p=0.818 n=6)
ZstdEncodeDecodeHighEntropyLong       66.95k ± 1%       66.81k ± 1%       ~ (p=0.394 n=6)
geomean                               218.5k            218.4k       -0.08%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     97.60Ki ± 11%   97.60Ki ± 11%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    27.69Ki ±  7%   27.40Ki ± 17%       ~ (p=0.613 n=6)
ZstdEncodeDecodeHighEntropyLong   34.51Ki ±  1%   33.97Ki ±  3%       ~ (p=0.121 n=6)
geomean                           45.35Ki         44.96Ki        -0.86%

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
DeflateEncode                     4.000 ± 0%   4.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.884        2.884       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.1k ± 0%       853.0k ± 0%       ~ (p=0.394 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.394 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.420 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.180 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.699 n=6)
geomean                70.44k            70.44k       -0.01%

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
EncodeSmall              1.030k ± 0%       1.029k ± 0%       ~ (p=0.794 n=6)
EncodeRecord             1.294k ± 1%       1.318k ± 7%  +1.86% (p=0.002 n=6)
AppendEncodeSmall         862.4 ± 0%        863.1 ± 0%       ~ (p=0.310 n=6)
AppendEncodeRecord       1.105k ± 1%       1.123k ± 0%  +1.61% (p=0.002 n=6)
geomean                  1.062k            1.071k       +0.86%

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
