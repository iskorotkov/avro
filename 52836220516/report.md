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
ArrayEncode_Int32_1B/n=10                    1.685k ± 2%       1.669k ± 4%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=100                   3.281k ± 1%       3.278k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=1000                  21.90k ± 0%       21.90k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=10                    1.753k ± 2%       1.739k ± 1%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=100                   3.924k ± 0%       3.930k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=1000                  28.40k ± 0%       28.40k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=10                  2.050k ± 0%       2.054k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=100                 7.053k ± 0%       7.035k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=1000                59.48k ± 0%       59.45k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=10                    1.696k ± 2%       1.705k ± 3%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=100                   3.260k ± 1%       3.277k ± 2%       ~ (p=0.329 n=6)
ArrayEncode_Int64_1B/n=1000                  21.90k ± 1%       21.94k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=10                    1.741k ± 1%       1.743k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=100                   3.928k ± 0%       3.929k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=1000                  28.36k ± 0%       28.39k ± 0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_Wide/n=10                  2.496k ± 0%       2.512k ± 1%       ~ (p=0.015 n=6)
ArrayEncode_Int64_Wide/n=100                 11.26k ± 0%       11.26k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=1000                101.3k ± 0%       101.2k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=10                    3.162k ± 1%       3.209k ± 4%       ~ (p=0.065 n=6)
ArrayDecode_Int32_1B/n=100                   5.511k ± 1%       5.540k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=1000                  35.20k ± 0%       35.15k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=10                    3.204k ± 1%       3.206k ± 2%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=100                   8.524k ± 0%       8.538k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=1000                  71.02k ± 0%       71.03k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=10                  3.465k ± 1%       3.468k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=100                 12.13k ± 0%       12.09k ± 0%       ~ (p=0.026 n=6)
ArrayDecode_Int32_Wide/n=1000                111.5k ± 1%       111.4k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=10                    2.936k ± 0%       2.931k ± 1%       ~ (p=0.565 n=6)
ArrayDecode_Int64_1B/n=100                   5.523k ± 1%       5.513k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=1000                  34.66k ± 1%       34.62k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=10                    3.357k ± 1%       3.357k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=100                   8.721k ± 1%       8.699k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=1000                  73.39k ± 0%       73.38k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10                  4.317k ± 1%       4.316k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=100                 20.61k ± 0%       20.65k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=1000                196.4k ± 0%       196.3k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=10                     2.656k ± 1%       2.649k ± 2%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=100                    4.464k ± 1%       4.477k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Float32/n=1000                   26.40k ± 0%       26.39k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=10                     2.771k ± 1%       2.762k ± 2%       ~ (p=0.485 n=6)
ArrayDecode_Float64/n=100                    4.806k ± 1%       4.802k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=1000                   28.96k ± 0%       29.05k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Bool/n=10                        2.935k ± 2%       2.932k ± 2%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=100                       6.825k ± 0%       6.815k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=1000                      48.89k ± 1%       48.82k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_String/n=10                      4.673k ± 1%       4.651k ± 2%       ~ (p=0.937 n=6)
ArrayDecode_String/n=100                     20.19k ± 1%       20.10k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_String/n=1000                    183.5k ± 1%       182.6k ± 0%       ~ (p=0.015 n=6)
UnionMapEncode/long                          3.079k ± 8%       3.107k ± 4%       ~ (p=1.000 n=6)
UnionMapEncode/string                        2.672k ± 4%       2.742k ± 4%       ~ (p=0.065 n=6)
TypeConvertersDecode/hit                      571.2 ± 1%        575.0 ± 2%       ~ (p=0.394 n=6)
TypeConvertersDecode/miss                     429.0 ± 0%        429.0 ± 0%       ~ (p=0.740 n=6)
GenericDecodeWithConverter                   5.121k ± 2%       5.097k ± 2%       ~ (p=0.937 n=6)
NullableUnionConverterDecode/ptr             2.784k ± 1%       2.788k ± 3%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/slice           2.705k ± 1%       2.712k ± 3%       ~ (p=0.290 n=6)
EmbeddedValDecode                            1.344k ± 2%       1.353k ± 1%       ~ (p=0.974 n=6)
EmbeddedPtrDecode                            1.352k ± 1%       1.352k ± 2%       ~ (p=0.894 n=6)
EmbeddedValEncode                            1.271k ± 7%       1.258k ± 5%       ~ (p=0.394 n=6)
EmbeddedPtrEncode                            1.238k ± 3%       1.240k ± 2%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/10              5.176k ± 2%       5.109k ± 5%       ~ (p=0.394 n=6)
EnumArrayTextMarshalerEncode/100             36.94k ± 0%       36.93k ± 0%       ~ (p=0.310 n=6)
EnumArrayTextMarshalerEncode/1000            358.6k ± 1%       358.8k ± 0%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=0                 1.187k ± 5%       1.213k ± 4%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=2                 1.228k ± 9%       1.249k ± 5%       ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=0               1.162k ± 8%       1.157k ± 6%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=99              5.436k ± 2%       5.431k ± 1%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/10                  20.30k ± 3%       19.87k ± 1%  -2.12% (p=0.009 n=6)
MapTextUnmarshalerDecode/100                 174.2k ± 1%       173.7k ± 5%       ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/1000                2.186M ± 5%       2.165M ± 3%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/10                    9.365k ± 4%       9.426k ± 3%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/100                   69.17k ± 0%       69.29k ± 0%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/1000                  758.1k ± 0%       758.5k ± 1%       ~ (p=0.485 n=6)
MapTimeKeyEncode/10                          12.17k ± 2%       12.07k ± 2%       ~ (p=0.310 n=6)
MapTimeKeyEncode/100                         94.72k ± 1%       94.93k ± 0%       ~ (p=0.589 n=6)
MapTimeKeyEncode/1000                        946.4k ± 0%       946.1k ± 1%       ~ (p=0.937 n=6)
SuperheroDecode                              3.985k ± 0%       3.990k ± 1%       ~ (p=0.197 n=6)
SuperheroEncode                              3.268k ± 0%       3.273k ± 1%       ~ (p=0.589 n=6)
PartialSuperheroDecode                       1.700k ± 0%       1.699k ± 1%       ~ (p=0.669 n=6)
SuperheroGenericDecode                       41.55k ± 1%       41.70k ± 1%       ~ (p=0.240 n=6)
SuperheroReadNext                            15.73k ± 2%       15.65k ± 4%       ~ (p=0.818 n=6)
SuperheroGenericEncode                       30.71k ± 2%       30.91k ± 2%       ~ (p=0.818 n=6)
SuperheroWriteFlush                          2.859k ± 1%       2.857k ± 1%       ~ (p=0.818 n=6)
MapDecode/n=10                               42.32k ± 1%       42.42k ± 1%       ~ (p=1.000 n=6)
MapDecode/n=50                               181.5k ± 1%       180.9k ± 1%       ~ (p=0.589 n=6)
MapDecode/n=200                              813.7k ± 0%       815.3k ± 1%       ~ (p=0.485 n=6)
MapGenericDecode/n=10                        127.6k ± 2%       127.8k ± 2%       ~ (p=0.818 n=6)
MapGenericDecode/n=50                        571.7k ± 1%       571.4k ± 1%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                       2.379M ± 1%       2.364M ± 1%       ~ (p=0.485 n=6)
DecodeSlabSize/128                           70.50k ± 1%       70.57k ± 1%       ~ (p=0.937 n=6)
DecodeSlabSize/512                           66.08k ± 1%       66.08k ± 1%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                          65.49k ± 0%       65.36k ± 1%       ~ (p=0.589 n=6)
DecodeSlabSize/4096                          64.91k ± 0%       65.04k ± 1%       ~ (p=0.394 n=6)
EncodeWriteBufSize/128                       50.02k ± 0%       50.00k ± 0%       ~ (p=0.240 n=6)
EncodeWriteBufSize/512                       49.59k ± 0%       49.59k ± 0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/1024                      49.58k ± 0%       49.58k ± 0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/4096                      49.53k ± 0%       49.53k ± 0%       ~ (p=0.937 n=6)
DecodeReadBufSize/128                        77.96k ± 1%       78.29k ± 1%       ~ (p=0.065 n=6)
DecodeReadBufSize/512                        69.83k ± 0%       69.94k ± 1%       ~ (p=0.240 n=6)
DecodeReadBufSize/1024                       68.35k ± 1%       68.62k ± 1%       ~ (p=0.180 n=6)
DecodeReadBufSize/4096                       68.56k ± 1%       68.23k ± 1%       ~ (p=0.180 n=6)
NullableUnionPtrDecode                        992.5 ± 2%        992.2 ± 2%       ~ (p=0.357 n=6)
NullableUnionSliceDecode                     1.133k ± 2%       1.133k ± 2%       ~ (p=0.818 n=6)
SkipUnionRecordDecode                        1.631k ± 1%       1.643k ± 1%       ~ (p=0.290 n=6)
SkipRecursiveUnionDecode                     5.211k ± 0%       5.210k ± 0%       ~ (p=0.900 n=6)
RecursiveRecordDecode                        76.01k ± 1%       75.89k ± 2%       ~ (p=0.699 n=6)
RecursiveArrayDecode                         243.6k ± 1%       245.1k ± 1%       ~ (p=0.132 n=6)
ResolvedRecordDecode                         1.896k ± 2%       1.886k ± 1%       ~ (p=0.937 n=6)
RecursiveReadNext                            2.483M ± 4%       2.583M ± 8%       ~ (p=0.485 n=6)
LargeBlockDecode/long_array                  2.602M ± 1%       2.598M ± 0%       ~ (p=0.310 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       28.23M ± 0%       ~ (p=0.699 n=6)
LargeBlockDecode/generic_array               83.31M ± 0%       83.34M ± 0%       ~ (p=0.485 n=6)
LargeBlockDecode/map                         85.75M ± 0%       85.67M ± 0%       ~ (p=0.041 n=6)
UnionConverterEncoderBuild/2                 86.23k ± 3%       84.86k ± 2%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/32                88.37k ± 0%       88.75k ± 1%       ~ (p=0.394 n=6)
UnionGenericDecode                           16.82k ± 2%       16.90k ± 1%       ~ (p=1.000 n=6)
UnionGenericEncode                           10.23k ± 2%       10.34k ± 2%       ~ (p=0.394 n=6)
UnionMapStructDecode                         13.53k ± 1%       13.60k ± 2%       ~ (p=0.699 n=6)
UnionResolvedStructDecode/registered         3.950k ± 0%       3.950k ± 2%       ~ (p=0.699 n=6)
UnionResolvedStructDecode/unregistered       12.67k ± 2%       12.72k ± 1%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                     50.63k ± 3%       50.01k ± 4%       ~ (p=0.240 n=6)
SchemaParse                                  540.4k ± 1%       543.8k ± 1%       ~ (p=0.180 n=6)
geomean                                      19.81k            19.83k       +0.07%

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
ArrayDecode_Int32_1B/n=1000                847.0 ±  0%       847.0 ±  1%       ~ (p=0.892 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                877.5 ±  0%       877.5 ±  0%       ~ (p=0.602 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              903.0 ±  0%       902.0 ±  1%       ~ (p=0.502 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                886.0 ±  0%       884.5 ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                954.5 ±  0%       954.0 ±  1%       ~ (p=0.970 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.087Ki ±  1%     1.079Ki ±  1%       ~ (p=0.128 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 844.5 ±  0%       843.0 ±  0%       ~ (p=0.351 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 885.0 ±  0%       885.0 ±  0%       ~ (p=0.515 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.5 ±  0%       824.0 ±  0%       ~ (p=0.545 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.835Ki ±  0%     9.827Ki ±  0%       ~ (p=0.288 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.5 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ± 17%       ~ (p=1.000 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.50 ±  1%       74.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.393Ki ±  0%     4.390Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                648.5 ±  0%       648.5 ±  0%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/100             4.885Ki ±  0%     4.882Ki ±  1%       ~ (p=0.968 n=6)
MapTextUnmarshalerDecode/1000            96.67Ki ±  0%     96.67Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.36Ki ±  2%     16.36Ki ±  2%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.529Ki ±  0%     2.531Ki ±  1%       ~ (p=0.314 n=6)
MapTimeKeyEncode/1000                    34.47Ki ±  3%     35.04Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            53.00 ±  0%       53.00 ±  2%       ~ (p=0.455 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.50 ±  5%       10.00 ± 10%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.021Ki ±  0%     2.023Ki ±  0%       ~ (p=0.859 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.626Ki ±  0%       ~ (p=0.706 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.750Ki ±  0%     2.749Ki ±  0%       ~ (p=0.294 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.23Ki ±  0%       ~ (p=0.364 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                    7.786Ki ±  0%     7.787Ki ±  0%       ~ (p=0.909 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.16Ki ±  0%       ~ (p=0.991 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.6Ki ±  0%       ~ (p=0.636 n=6)
DecodeSlabSize/128                       3.206Ki ±  0%     3.207Ki ±  0%       ~ (p=0.615 n=6)
DecodeSlabSize/512                       2.704Ki ±  0%     2.703Ki ±  0%       ~ (p=0.513 n=6)
DecodeSlabSize/1024                      2.636Ki ±  0%     2.638Ki ±  0%       ~ (p=0.052 n=6)
DecodeSlabSize/4096                      2.632Ki ±  1%     2.636Ki ±  1%       ~ (p=0.948 n=6)
EncodeWriteBufSize/128                     91.50 ±  4%       90.50 ±  3%       ~ (p=0.305 n=6)
EncodeWriteBufSize/512                     73.00 ±  3%       73.00 ±  3%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024                    69.00 ± 12%       69.00 ±  1%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096                    18.00 ±  0%       18.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                    4.158Ki ±  0%     4.159Ki ±  0%       ~ (p=0.567 n=6)
DecodeReadBufSize/512                    3.986Ki ±  0%     3.986Ki ±  0%       ~ (p=0.952 n=6)
DecodeReadBufSize/1024                   4.391Ki ±  0%     4.391Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                   7.360Ki ±  0%     7.359Ki ±  0%       ~ (p=0.483 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.952 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        721.6Ki ±  0%     721.5Ki ±  0%       ~ (p=0.100 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.556 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.524 n=6)
UnionConverterEncoderBuild/2             8.046Ki ±  0%     8.070Ki ±  0%       ~ (p=0.126 n=6)
UnionConverterEncoderBuild/32            8.222Ki ±  1%     8.212Ki ±  0%       ~ (p=0.818 n=6)
UnionGenericDecode                       1.254Ki ±  0%     1.255Ki ±  0%       ~ (p=0.407 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  4%       ~ (p=1.000 n=6)
UnionMapStructDecode                       918.5 ±  0%       918.0 ±  0%       ~ (p=0.429 n=6)
UnionResolvedStructDecode/registered       114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     901.5 ±  0%       901.0 ±  0%       ~ (p=0.545 n=6)
CodecBuildDisableCaching                 3.785Ki ±  0%     3.785Ki ±  0%       ~ (p=0.407 n=6)
SchemaParse                              39.92Ki ±  0%     39.94Ki ±  0%       ~ (p=0.955 n=6)
geomean                                                ²                  -0.04%               ²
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
MapDecode/n=10                            57.00 ± 0%      57.00 ± 2%       ~ (p=1.000 n=6)
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.041k ± 0%     3.041k ± 0%       ~ (p=1.000 n=6)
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
LargeBlockDecode/record_array             52.00 ± 4%      53.00 ± 2%       ~ (p=0.556 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.524 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=0.455 n=6)
UnionConverterEncoderBuild/32             202.5 ± 0%      202.0 ± 0%       ~ (p=0.182 n=6)
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                +0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.510M ± 1%       1.508M ± 1%       ~ (p=0.699 n=6)
ZstdEncodeDecodeLowEntropyLong        104.0k ± 2%       104.2k ± 2%       ~ (p=0.699 n=6)
ZstdEncodeDecodeHighEntropyLong       68.06k ± 4%       68.16k ± 4%       ~ (p=1.000 n=6)
geomean                               220.3k            220.4k       +0.07%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    37.08Ki ± 4%   36.26Ki ± 5%       ~ (p=0.171 n=6)
ZstdEncodeDecodeHighEntropyLong   36.74Ki ± 1%   36.50Ki ± 1%       ~ (p=0.372 n=6)
geomean                           61.20Ki        60.61Ki       -0.97%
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
Crc64/64KB             853.3k ± 0%       853.1k ± 0%       ~ (p=0.093 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.061 n=6)
Crc64/1KB              13.39k ± 0%       13.40k ± 0%       ~ (p=0.190 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.394 n=6)
Sum/LittleEndian       53.35k ± 0%       53.36k ± 0%       ~ (p=0.589 n=6)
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
