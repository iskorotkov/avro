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
ArrayEncode_Int32_1B/n=10                    1.670k ± 2%      1.663k ±  1%       ~ (p=0.240 n=6)
ArrayEncode_Int32_1B/n=100                   3.270k ± 1%      3.269k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=1000                  21.88k ± 1%      21.88k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=10                    1.727k ± 2%      1.729k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=100                   3.921k ± 0%      3.927k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=1000                  28.36k ± 0%      28.35k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=10                  2.051k ± 1%      2.049k ±  1%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=100                 7.039k ± 0%      7.039k ±  0%       ~ (p=0.669 n=6)
ArrayEncode_Int32_Wide/n=1000                59.42k ± 0%      59.38k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=10                    1.681k ± 1%      1.688k ±  2%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=100                   3.266k ± 1%      3.260k ±  0%       ~ (p=0.041 n=6)
ArrayEncode_Int64_1B/n=1000                  21.87k ± 0%      21.87k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=10                    1.731k ± 0%      1.726k ±  1%       ~ (p=0.457 n=6)
ArrayEncode_Int64_2B/n=100                   3.920k ± 0%      3.918k ±  1%       ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=1000                  28.33k ± 0%      28.31k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_Wide/n=10                  2.491k ± 0%      2.488k ±  1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=100                 11.23k ± 0%      11.26k ±  0%       ~ (p=0.132 n=6)
ArrayEncode_Int64_Wide/n=1000                101.2k ± 0%      101.1k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=10                    3.089k ± 2%      3.068k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=100                   5.517k ± 1%      5.516k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=1000                  35.13k ± 0%      35.15k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=10                    3.175k ± 1%      3.187k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int32_2B/n=100                   8.533k ± 0%      8.532k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=1000                  71.00k ± 1%      70.96k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=10                  3.464k ± 1%      3.454k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=100                 12.10k ± 1%      12.13k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=1000                111.4k ± 0%      111.5k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10                    2.925k ± 1%      2.921k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=100                   5.512k ± 1%      5.524k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=1000                  34.60k ± 1%      34.64k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int64_2B/n=10                    3.331k ± 1%      3.332k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=100                   8.717k ± 0%      8.720k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=1000                  73.34k ± 1%      73.36k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=10                  4.301k ± 1%      4.301k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                 20.62k ± 0%      20.62k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=1000                196.3k ± 0%      196.4k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10                     2.640k ± 1%      2.638k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=100                    4.470k ± 1%      4.463k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=1000                   26.35k ± 1%      26.35k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=10                     2.744k ± 1%      2.740k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=100                    4.811k ± 1%      4.810k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=1000                   29.08k ± 1%      29.01k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Bool/n=10                        2.930k ± 2%      2.931k ±  2%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=100                       6.827k ± 1%      6.845k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=1000                      48.78k ± 0%      48.90k ±  0%  +0.23% (p=0.009 n=6)
ArrayDecode_String/n=10                      4.673k ± 1%      4.623k ±  3%       ~ (p=0.485 n=6)
ArrayDecode_String/n=100                     20.20k ± 0%      20.14k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_String/n=1000                    183.4k ± 1%      183.3k ±  1%       ~ (p=0.937 n=6)
UnionMapEncode/long                          3.095k ± 6%      3.035k ±  8%       ~ (p=1.000 n=6)
UnionMapEncode/string                        2.669k ± 5%      2.693k ±  5%       ~ (p=0.937 n=6)
TypeConvertersDecode/hit                      571.1 ± 0%       573.3 ±  3%       ~ (p=0.814 n=6)
TypeConvertersDecode/miss                     428.9 ± 0%       428.9 ±  0%       ~ (p=0.504 n=6)
GenericDecodeWithConverter                   5.100k ± 1%      5.093k ±  2%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr             2.773k ± 1%      2.776k ±  0%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/slice           2.704k ± 1%      2.703k ±  1%       ~ (p=0.937 n=6)
EmbeddedValDecode                            1.338k ± 2%      1.336k ±  2%       ~ (p=0.784 n=6)
EmbeddedPtrDecode                            1.348k ± 2%      1.347k ±  2%       ~ (p=0.965 n=6)
EmbeddedValEncode                            1.256k ± 4%      1.231k ±  1%       ~ (p=0.054 n=6)
EmbeddedPtrEncode                            1.257k ± 2%      1.234k ±  2%       ~ (p=0.087 n=6)
EnumArrayTextMarshalerEncode/10              5.079k ± 2%      5.046k ±  1%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/100             36.91k ± 0%      36.89k ±  0%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/1000            358.4k ± 0%      358.3k ±  0%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=0                 1.160k ± 4%      1.162k ±  3%       ~ (p=0.937 n=6)
EnumEncode/symbols=3/index=2                 1.219k ± 2%      1.219k ±  2%       ~ (p=1.000 n=6)
EnumEncode/symbols=100/index=0               1.143k ± 2%      1.137k ±  2%       ~ (p=1.000 n=6)
EnumEncode/symbols=100/index=99              5.395k ± 0%      5.403k ±  0%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/10                  19.84k ± 3%      19.79k ±  2%       ~ (p=0.485 n=6)
MapTextUnmarshalerDecode/100                 173.2k ± 4%      169.9k ±  4%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/1000                2.137M ± 3%      2.094M ±  3%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/10                    9.316k ± 1%      9.315k ±  2%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/100                   69.06k ± 0%      69.06k ±  0%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/1000                  756.8k ± 0%      755.7k ±  0%       ~ (p=0.180 n=6)
MapTimeKeyEncode/10                          11.96k ± 2%      11.97k ±  1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                         94.71k ± 0%      94.71k ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                        945.2k ± 0%      944.2k ±  0%       ~ (p=0.041 n=6)
SuperheroDecode                              3.937k ± 1%      3.936k ±  0%       ~ (p=1.000 n=6)
SuperheroEncode                              3.250k ± 1%      3.259k ±  1%       ~ (p=0.699 n=6)
PartialSuperheroDecode                       1.691k ± 2%      1.714k ±  1%       ~ (p=0.394 n=6)
SuperheroGenericDecode                       41.51k ± 2%      40.71k ±  2%       ~ (p=0.093 n=6)
SuperheroReadNext                            15.38k ± 2%      15.59k ± 10%       ~ (p=0.240 n=6)
SuperheroGenericEncode                       30.24k ± 2%      30.52k ±  1%       ~ (p=0.589 n=6)
SuperheroWriteFlush                          2.853k ± 1%      2.852k ±  1%       ~ (p=0.818 n=6)
MapDecode/n=10                               41.87k ± 1%      41.69k ±  1%       ~ (p=0.485 n=6)
MapDecode/n=50                               182.1k ± 1%      181.5k ±  1%       ~ (p=0.589 n=6)
MapDecode/n=200                              812.5k ± 1%      811.2k ±  1%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                        125.2k ± 2%      124.9k ±  2%       ~ (p=0.818 n=6)
MapGenericDecode/n=50                        570.8k ± 1%      569.8k ±  1%       ~ (p=0.589 n=6)
MapGenericDecode/n=200                       2.360M ± 1%      2.346M ±  1%       ~ (p=0.041 n=6)
DecodeSlabSize/128                           70.32k ± 1%      69.83k ±  1%       ~ (p=0.026 n=6)
DecodeSlabSize/512                           65.65k ± 1%      65.61k ±  1%       ~ (p=0.818 n=6)
DecodeSlabSize/1024                          65.06k ± 1%      65.05k ±  1%       ~ (p=0.937 n=6)
DecodeSlabSize/4096                          64.75k ± 0%      64.82k ±  1%       ~ (p=0.394 n=6)
EncodeWriteBufSize/128                       49.77k ± 0%      49.75k ±  0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/512                       49.43k ± 0%      49.45k ±  0%       ~ (p=0.240 n=6)
EncodeWriteBufSize/1024                      49.41k ± 0%      49.46k ±  0%       ~ (p=0.065 n=6)
EncodeWriteBufSize/4096                      49.39k ± 0%      49.42k ±  0%       ~ (p=0.310 n=6)
DecodeReadBufSize/128                        77.52k ± 0%      77.52k ±  0%       ~ (p=0.937 n=6)
DecodeReadBufSize/512                        69.45k ± 1%      69.40k ±  1%       ~ (p=0.589 n=6)
DecodeReadBufSize/1024                       68.06k ± 0%      68.33k ±  0%       ~ (p=0.132 n=6)
DecodeReadBufSize/4096                       67.98k ± 0%      67.93k ±  1%       ~ (p=0.699 n=6)
NullableUnionPtrDecode                        991.4 ± 2%       967.3 ±  2%       ~ (p=0.026 n=6)
NullableUnionSliceDecode                     1.130k ± 2%      1.131k ±  3%       ~ (p=0.818 n=6)
SkipUnionRecordDecode                        1.639k ± 2%      1.639k ±  1%       ~ (p=0.675 n=6)
SkipRecursiveUnionDecode                     5.215k ± 0%      5.208k ±  0%       ~ (p=0.589 n=6)
RecursiveRecordDecode                        75.77k ± 1%      75.19k ±  2%       ~ (p=0.240 n=6)
RecursiveArrayDecode                         243.4k ± 1%      244.3k ±  1%       ~ (p=0.699 n=6)
ResolvedRecordDecode                         1.880k ± 1%      1.882k ±  1%       ~ (p=0.368 n=6)
RecursiveReadNext                            2.470M ± 7%      2.458M ±  3%       ~ (p=0.937 n=6)
LargeBlockDecode/long_array                  2.598M ± 0%      2.596M ±  0%       ~ (p=0.310 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      28.23M ±  0%       ~ (p=0.699 n=6)
LargeBlockDecode/generic_array               83.31M ± 0%      83.31M ±  0%       ~ (p=0.937 n=6)
LargeBlockDecode/map                         85.73M ± 0%      85.68M ±  0%       ~ (p=0.485 n=6)
UnionConverterEncoderBuild/2                 85.45k ± 1%      85.29k ±  1%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32                85.53k ± 1%      85.58k ±  2%       ~ (p=0.937 n=6)
UnionGenericDecode                           16.59k ± 1%      16.59k ±  1%       ~ (p=0.937 n=6)
UnionGenericEncode                           10.07k ± 3%      10.23k ±  2%       ~ (p=0.699 n=6)
UnionMapStructDecode                         13.39k ± 1%      13.43k ±  1%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/registered         3.864k ± 0%      3.848k ±  2%       ~ (p=0.394 n=6)
UnionResolvedStructDecode/unregistered       12.61k ± 1%      12.54k ±  1%       ~ (p=0.240 n=6)
CodecBuildDisableCaching                     50.70k ± 2%      50.63k ±  2%       ~ (p=0.310 n=6)
SchemaParse                                  539.4k ± 1%      540.6k ±  2%       ~ (p=0.589 n=6)
geomean                                      19.72k           19.70k        -0.12%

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
ArrayDecode_Int32_1B/n=1000                836.0 ±  0%       836.0 ±  0%       ~ (p=0.874 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                860.0 ±  1%       859.0 ±  0%       ~ (p=0.123 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              879.0 ±  0%       878.0 ±  0%       ~ (p=0.470 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                865.0 ±  0%       863.5 ±  1%       ~ (p=0.537 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                921.0 ±  0%       916.0 ±  1%       ~ (p=0.037 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       808.0 ±  0%       ~ (p=0.567 n=6)
ArrayDecode_Int64_Wide/n=1000            1.015Ki ±  2%     1.013Ki ±  3%       ~ (p=0.418 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 834.0 ±  0%       834.0 ±  0%       ~ (p=0.803 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 866.0 ±  0%       865.0 ±  0%       ~ (p=0.550 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ±  0%       820.0 ±  1%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=0.455 n=6)
ArrayDecode_String/n=1000                9.603Ki ±  0%     9.603Ki ±  0%       ~ (p=0.974 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ±  0%       414.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.361Ki ±  0%     4.360Ki ±  0%       ~ (p=0.076 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                646.0 ±  0%       645.0 ±  0%       ~ (p=0.405 n=6)
MapTextUnmarshalerDecode/100             4.892Ki ±  0%     4.892Ki ±  0%       ~ (p=0.942 n=6)
MapTextUnmarshalerDecode/1000            96.79Ki ±  0%     96.79Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.58Ki ±  1%     15.64Ki ±  0%       ~ (p=0.675 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.511Ki ±  0%     2.511Ki ±  0%       ~ (p=0.636 n=6)
MapTimeKeyEncode/1000                    32.11Ki ±  2%     31.54Ki ±  0%       ~ (p=0.015 n=6)
SuperheroDecode                            51.00 ±  2%       51.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.015Ki ±  0%     2.014Ki ±  0%       ~ (p=0.119 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±  0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.739Ki ±  0%     2.739Ki ±  0%       ~ (p=1.000 n=6)
MapDecode/n=50                           11.25Ki ±  0%     11.25Ki ±  0%       ~ (p=0.831 n=6)
MapDecode/n=200                          54.64Ki ±  0%     54.64Ki ±  0%       ~ (p=0.955 n=6)
MapGenericDecode/n=10                    7.764Ki ±  0%     7.767Ki ±  0%       ~ (p=0.355 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.13Ki ±  0%       ~ (p=0.416 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.955 n=6)
DecodeSlabSize/128                       3.185Ki ±  0%     3.184Ki ±  0%       ~ (p=0.260 n=6)
DecodeSlabSize/512                       2.684Ki ±  0%     2.684Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                      2.615Ki ±  0%     2.616Ki ±  0%       ~ (p=0.426 n=6)
DecodeSlabSize/4096                      2.621Ki ±  0%     2.621Ki ±  1%       ~ (p=0.900 n=6)
EncodeWriteBufSize/128                     68.00 ±  6%       68.00 ±  4%       ~ (p=1.000 n=6)
EncodeWriteBufSize/512                     53.50 ±  5%       55.00 ±  4%       ~ (p=0.284 n=6)
EncodeWriteBufSize/1024                    51.00 ±  4%       53.00 ±  8%       ~ (p=0.225 n=6)
EncodeWriteBufSize/4096                    13.00 ±  8%       14.00 ± 14%       ~ (p=0.275 n=6)
DecodeReadBufSize/128                    4.135Ki ±  0%     4.134Ki ±  0%       ~ (p=0.502 n=6)
DecodeReadBufSize/512                    3.967Ki ±  0%     3.966Ki ±  0%       ~ (p=0.727 n=6)
DecodeReadBufSize/1024                   4.370Ki ±  0%     4.371Ki ±  0%       ~ (p=0.364 n=6)
DecodeReadBufSize/4096                   7.340Ki ±  0%     7.340Ki ±  0%       ~ (p=0.634 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.500 ± 20%       2.000 ± 50%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.43Ki ±  0%       ~ (p=0.126 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ±  0%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.067 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.206 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.675 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.177 n=6)
UnionConverterEncoderBuild/2             8.042Ki ±  1%     8.059Ki ±  0%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/32            8.169Ki ±  0%     8.180Ki ±  0%       ~ (p=0.563 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=0.545 n=6)
UnionGenericEncode                         25.00 ±  4%       25.00 ±  4%       ~ (p=1.000 n=6)
UnionMapStructDecode                       916.0 ±  0%       917.0 ±  0%       ~ (p=0.242 n=6)
UnionResolvedStructDecode/registered       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     899.0 ±  0%       899.0 ±  0%       ~ (p=0.455 n=6)
CodecBuildDisableCaching                 3.779Ki ±  0%     3.779Ki ±  0%       ~ (p=0.545 n=6)
SchemaParse                              39.93Ki ±  0%     39.94Ki ±  0%       ~ (p=0.504 n=6)
geomean                                                ²                  -0.09%               ²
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
DecodeSlabSize/128                        26.00 ± 0%      26.00 ± 4%       ~ (p=1.000 n=6)
DecodeSlabSize/512                        6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 0%      11.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ± 0%      7.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 1%      123.0 ± 0%       ~ (p=1.000 n=6)
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             53.00 ± 4%      52.00 ± 2%       ~ (p=0.206 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.675 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.177 n=6)
UnionConverterEncoderBuild/2              201.5 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                -0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.505M ± 1%       1.507M ± 1%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong        103.5k ± 2%       104.0k ± 1%       ~ (p=0.589 n=6)
ZstdEncodeDecodeHighEntropyLong       67.18k ± 2%       67.19k ± 2%       ~ (p=1.000 n=6)
geomean                               218.7k            219.2k       +0.20%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     122.8Ki ± 0%   122.8Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    30.30Ki ± 6%   31.76Ki ± 4%       ~ (p=0.102 n=6)
ZstdEncodeDecodeHighEntropyLong   34.98Ki ± 3%   34.98Ki ± 2%       ~ (p=0.699 n=6)
geomean                           50.68Ki        51.49Ki       +1.59%
¹ all samples are equal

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
Crc64/64KB             853.1k ± 0%       853.1k ± 0%       ~ (p=0.937 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.418 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.100 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.394 n=6)
Sum/LittleEndian       53.34k ± 0%       53.35k ± 0%       ~ (p=0.818 n=6)
geomean                70.44k            70.45k       +0.01%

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
