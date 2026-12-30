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
ArrayEncode_Int32_1B/n=10                   1.657k ±  1%       1.668k ± 1%       ~ (p=0.026 n=6)
ArrayEncode_Int32_1B/n=100                  3.275k ±  1%       3.274k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_1B/n=1000                 21.87k ±  0%       21.86k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=10                   1.727k ±  0%       1.730k ± 1%       ~ (p=0.180 n=6)
ArrayEncode_Int32_2B/n=100                  3.925k ±  0%       3.926k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=1000                 28.36k ±  0%       28.36k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=10                 2.051k ±  0%       2.046k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=100                7.035k ±  0%       7.040k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_Wide/n=1000               59.40k ±  0%       59.36k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=10                   1.676k ±  1%       1.694k ± 1%       ~ (p=0.132 n=6)
ArrayEncode_Int64_1B/n=100                  3.271k ±  0%       3.269k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=1000                 21.87k ±  0%       21.89k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_2B/n=10                   1.726k ±  0%       1.729k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=100                  3.925k ±  0%       3.928k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                 28.36k ±  0%       28.35k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=10                 2.493k ±  1%       2.495k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=100                11.24k ±  0%       11.25k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_Wide/n=1000               101.0k ±  0%       101.1k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=10                   3.066k ±  1%       3.057k ± 3%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=100                  5.508k ±  1%       5.524k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=1000                 35.22k ±  1%       35.22k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=10                   3.150k ±  1%       3.154k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=100                  8.558k ±  1%       8.556k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=1000                 70.93k ±  0%       71.07k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=10                 3.445k ±  1%       3.453k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_Int32_Wide/n=100                12.12k ±  0%       12.10k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  1%       111.2k ± 0%       ~ (p=0.065 n=6)
ArrayDecode_Int64_1B/n=10                   2.924k ±  1%       2.922k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=100                  5.516k ±  1%       5.520k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=1000                 34.54k ±  1%       34.66k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Int64_2B/n=10                   3.314k ±  0%       3.318k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=100                  8.705k ±  0%       8.707k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=1000                 73.26k ±  0%       73.34k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10                 4.282k ±  1%       4.290k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Int64_Wide/n=100                20.62k ±  0%       20.64k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=1000               196.4k ±  1%       196.4k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=10                    2.642k ±  1%       2.632k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Float32/n=100                   4.472k ±  1%       4.479k ± 0%       ~ (p=0.509 n=6)
ArrayDecode_Float32/n=1000                  26.30k ±  1%       26.39k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=10                    2.702k ±  2%       2.731k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Float64/n=100                   4.816k ±  1%       4.816k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=1000                  28.93k ±  1%       29.07k ± 1%       ~ (p=0.041 n=6)
ArrayDecode_Bool/n=10                       2.878k ±  1%       2.905k ± 1%       ~ (p=0.015 n=6)
ArrayDecode_Bool/n=100                      6.809k ±  0%       6.819k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Bool/n=1000                     48.80k ±  1%       48.93k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=10                     4.595k ±  2%       4.640k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=100                    20.12k ±  1%       20.17k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_String/n=1000                   183.1k ±  1%       182.2k ± 1%       ~ (p=0.310 n=6)
UnionMapEncode/long                         2.875k ±  8%       2.958k ± 3%       ~ (p=0.394 n=6)
UnionMapEncode/string                       2.586k ±  2%       2.640k ± 3%       ~ (p=0.026 n=6)
TypeConvertersDecode/hit                     572.5 ±  1%        570.9 ± 2%       ~ (p=0.513 n=6)
TypeConvertersDecode/miss                    428.8 ± 15%        428.8 ± 0%       ~ (p=0.835 n=6)
GenericDecodeWithConverter                  5.067k ±  0%       5.069k ± 0%       ~ (p=0.786 n=6)
NullableUnionConverterDecode/ptr            2.766k ±  0%       2.769k ± 1%       ~ (p=0.372 n=6)
NullableUnionConverterDecode/slice          2.698k ±  0%       2.704k ± 0%       ~ (p=0.132 n=6)
EmbeddedValDecode                           1.347k ±  1%       1.335k ± 2%       ~ (p=0.506 n=6)
EmbeddedPtrDecode                           1.368k ±  2%       1.356k ± 1%       ~ (p=0.853 n=6)
EmbeddedValEncode                           1.230k ±  2%       1.243k ± 1%       ~ (p=0.563 n=6)
EmbeddedPtrEncode                           1.245k ±  1%       1.232k ± 2%       ~ (p=0.240 n=6)
EnumArrayTextMarshalerEncode/10             5.049k ±  2%       5.050k ± 2%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/100            36.87k ±  0%       36.86k ± 0%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/1000           357.9k ±  0%       357.9k ± 1%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=0                1.150k ±  4%       1.177k ± 4%       ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=2                1.207k ±  2%       1.218k ± 7%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=0              1.141k ±  3%       1.154k ± 6%       ~ (p=0.394 n=6)
EnumEncode/symbols=100/index=99             5.387k ±  1%       5.397k ± 1%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/10                 19.59k ±  2%       19.68k ± 1%       ~ (p=0.093 n=6)
MapTextUnmarshalerDecode/100                173.3k ±  4%       173.3k ± 5%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/1000               2.140M ±  3%       2.120M ± 3%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/10                   9.280k ±  1%       9.307k ± 1%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/100                  68.92k ±  0%       69.10k ± 0%       ~ (p=0.310 n=6)
MapTextMarshalerEncode/1000                 756.1k ±  0%       754.7k ± 0%       ~ (p=0.699 n=6)
MapTimeKeyEncode/10                         11.96k ±  2%       11.91k ± 4%       ~ (p=0.485 n=6)
MapTimeKeyEncode/100                        94.69k ±  0%       94.67k ± 0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/1000                       944.5k ±  0%       945.1k ± 0%       ~ (p=0.394 n=6)
SuperheroDecode                             3.922k ±  1%       3.917k ± 1%       ~ (p=1.000 n=6)
SuperheroEncode                             3.253k ±  1%       3.251k ± 1%       ~ (p=0.623 n=6)
PartialSuperheroDecode                      1.699k ±  1%       1.687k ± 1%       ~ (p=0.900 n=6)
SuperheroGenericDecode                      40.80k ±  2%       40.67k ± 1%       ~ (p=0.240 n=6)
SuperheroReadNext                           15.31k ±  2%       15.27k ± 3%       ~ (p=0.937 n=6)
SuperheroGenericEncode                      30.64k ±  2%       30.67k ± 2%       ~ (p=0.485 n=6)
SuperheroWriteFlush                         2.838k ±  1%       2.848k ± 1%       ~ (p=0.818 n=6)
MapDecode/n=10                              41.49k ±  1%       41.55k ± 0%       ~ (p=0.485 n=6)
MapDecode/n=50                              181.6k ±  1%       181.4k ± 1%       ~ (p=0.937 n=6)
MapDecode/n=200                             808.9k ±  1%       811.2k ± 0%       ~ (p=0.485 n=6)
MapGenericDecode/n=10                       125.8k ±  2%       125.2k ± 1%       ~ (p=0.589 n=6)
MapGenericDecode/n=50                       574.1k ±  2%       569.8k ± 1%       ~ (p=0.132 n=6)
MapGenericDecode/n=200                      2.346M ±  2%       2.343M ± 2%       ~ (p=0.699 n=6)
DecodeSlabSize/128                          69.65k ±  1%       69.66k ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/512                          65.43k ±  0%       65.45k ± 0%       ~ (p=0.818 n=6)
DecodeSlabSize/1024                         64.90k ±  0%       64.78k ± 1%       ~ (p=0.310 n=6)
DecodeSlabSize/4096                         64.41k ±  0%       64.43k ± 0%       ~ (p=0.734 n=6)
EncodeWriteBufSize/128                      49.63k ±  0%       49.67k ± 0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/512                      49.36k ±  0%       49.38k ± 0%       ~ (p=0.065 n=6)
EncodeWriteBufSize/1024                     49.35k ±  0%       49.36k ± 0%  +0.02% (p=0.002 n=6)
EncodeWriteBufSize/4096                     49.34k ±  0%       49.36k ± 0%       ~ (p=0.180 n=6)
DecodeReadBufSize/128                       77.26k ±  0%       77.39k ± 0%       ~ (p=0.093 n=6)
DecodeReadBufSize/512                       69.61k ±  0%       69.48k ± 0%       ~ (p=0.240 n=6)
DecodeReadBufSize/1024                      67.98k ±  0%       68.04k ± 1%       ~ (p=0.818 n=6)
DecodeReadBufSize/4096                      67.70k ±  0%       67.83k ± 0%       ~ (p=0.240 n=6)
NullableUnionPtrDecode                       990.8 ±  2%        978.8 ± 1%       ~ (p=0.457 n=6)
NullableUnionSliceDecode                    1.117k ±  1%       1.134k ± 2%       ~ (p=0.240 n=6)
SkipUnionRecordDecode                       1.636k ±  2%       1.637k ± 1%       ~ (p=0.673 n=6)
SkipRecursiveUnionDecode                    5.211k ±  0%       5.212k ± 0%       ~ (p=0.589 n=6)
RecursiveRecordDecode                       75.57k ±  1%       75.28k ± 1%       ~ (p=0.589 n=6)
RecursiveArrayDecode                        243.7k ±  1%       244.3k ± 1%       ~ (p=0.394 n=6)
ResolvedRecordDecode                        1.881k ±  1%       1.894k ± 2%       ~ (p=0.426 n=6)
RecursiveReadNext                           2.473M ±  3%       2.467M ± 6%       ~ (p=0.699 n=6)
LargeBlockDecode/long_array                 2.595M ±  0%       2.599M ± 0%       ~ (p=0.180 n=6)
LargeBlockDecode/record_array               28.23M ±  0%       28.23M ± 0%       ~ (p=0.937 n=6)
LargeBlockDecode/generic_array              83.39M ±  0%       83.33M ± 0%       ~ (p=0.132 n=6)
LargeBlockDecode/map                        85.73M ±  0%       85.77M ± 0%       ~ (p=0.589 n=6)
UnionConverterEncoderBuild/2                86.21k ±  1%       85.44k ± 2%       ~ (p=0.026 n=6)
UnionConverterEncoderBuild/32               84.61k ±  1%       84.46k ± 1%       ~ (p=0.310 n=6)
UnionGenericDecode                          16.64k ±  1%       16.60k ± 1%       ~ (p=1.000 n=6)
UnionGenericEncode                          10.21k ±  2%       10.23k ± 1%       ~ (p=0.937 n=6)
UnionMapStructDecode                        13.40k ±  1%       13.45k ± 2%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered        3.831k ±  0%       3.838k ± 0%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/unregistered      12.56k ±  1%       12.62k ± 1%       ~ (p=0.699 n=6)
CodecBuildDisableCaching                    49.98k ±  1%       50.45k ± 2%       ~ (p=0.485 n=6)
SchemaParse                                 538.4k ±  1%       540.6k ± 2%       ~ (p=0.132 n=6)
geomean                                     19.66k             19.69k       +0.12%

                                       │    base.txt    │               head.txt               │
                                       │      B/op      │     B/op      vs base                │
ArrayEncode_Int32_1B/n=10                  40.00 ± 0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                 136.0 ± 0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000              1.148Ki ± 0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                  48.00 ± 0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                 232.0 ± 0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000              2.023Ki ± 0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10                72.00 ± 0%       72.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100               440.0 ± 0%       440.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000            4.023Ki ± 0%     4.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                  40.00 ± 0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                 136.0 ± 0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000              1.148Ki ± 0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                  48.00 ± 0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                 232.0 ± 0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000              2.023Ki ± 0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10                120.0 ± 0%       120.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100               920.0 ± 0%       920.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000            8.023Ki ± 0%     8.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                  808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                 808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000                832.0 ± 0%       832.0 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                851.0 ± 0%       851.0 ± 0%       ~ (p=0.864 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              865.0 ± 0%       865.0 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                855.5 ± 0%       855.5 ± 0%       ~ (p=0.989 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                898.5 ± 0%       897.5 ± 0%       ~ (p=0.760 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              996.0 ± 0%       996.0 ± 0%       ~ (p=0.758 n=6)
ArrayDecode_Float32/n=10                   808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 829.0 ± 0%       830.5 ± 0%       ~ (p=0.080 n=6)
ArrayDecode_Float64/n=10                   808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 855.5 ± 0%       855.5 ± 0%       ~ (p=0.840 n=6)
ArrayDecode_Bool/n=10                      808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    818.0 ± 0%       818.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                  1.789Ki ± 0%     1.789Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ± 0%     1.799Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.457Ki ± 0%     9.457Ki ± 0%       ~ (p=0.589 n=6)
UnionMapEncode/long                        2.000 ± 0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ± 0%       8.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ± 0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ± 0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ± 0%       414.0 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr           24.00 ± 0%       24.00 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ± 0%       53.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ± 0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ± 0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ± 0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ± 0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ± 1%       73.00 ± 0%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ± 0%       456.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.345Ki ± 0%     4.343Ki ± 0%       ~ (p=0.232 n=6)
EnumEncode/symbols=3/index=0               17.00 ± 0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ± 0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ± 0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ± 0%       19.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.0 ± 0%       645.0 ± 0%       ~ (p=0.864 n=6)
MapTextUnmarshalerDecode/100             4.883Ki ± 0%     4.885Ki ± 0%       ~ (p=0.532 n=6)
MapTextUnmarshalerDecode/1000            96.82Ki ± 0%     96.82Ki ± 0%       ~ (p=0.775 n=6)
MapTextMarshalerEncode/10                  344.0 ± 0%       344.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ± 0%     1.430Ki ± 0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/1000              15.25Ki ± 0%     15.25Ki ± 0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        441.0 ± 0%       441.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.501Ki ± 0%     2.501Ki ± 0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    30.62Ki ± 2%     30.62Ki ± 0%       ~ (p=1.000 n=6)
SuperheroDecode                            50.00 ± 0%       50.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ± 0%       113.0 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ± 0%       10.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.010Ki ± 0%     2.009Ki ± 0%       ~ (p=0.251 n=6)
SuperheroReadNext                        1.625Ki ± 0%     1.625Ki ± 0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ± 0%       112.0 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ± 0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.736Ki ± 0%     2.734Ki ± 0%       ~ (p=0.602 n=6)
MapDecode/n=50                           11.24Ki ± 0%     11.24Ki ± 0%       ~ (p=0.911 n=6)
MapDecode/n=200                          54.63Ki ± 0%     54.66Ki ± 0%       ~ (p=0.675 n=6)
MapGenericDecode/n=10                    7.762Ki ± 0%     7.758Ki ± 0%       ~ (p=0.063 n=6)
MapGenericDecode/n=50                    34.14Ki ± 0%     34.17Ki ± 0%       ~ (p=0.219 n=6)
MapGenericDecode/n=200                   149.5Ki ± 0%     149.4Ki ± 0%       ~ (p=0.448 n=6)
DecodeSlabSize/128                       3.171Ki ± 0%     3.171Ki ± 0%       ~ (p=0.489 n=6)
DecodeSlabSize/512                       2.672Ki ± 0%     2.672Ki ± 0%       ~ (p=0.407 n=6)
DecodeSlabSize/1024                      2.606Ki ± 0%     2.605Ki ± 0%       ~ (p=0.372 n=6)
DecodeSlabSize/4096                      2.604Ki ± 0%     2.605Ki ± 0%       ~ (p=0.825 n=6)
EncodeWriteBufSize/128                     54.50 ± 3%       53.50 ± 5%       ~ (p=0.762 n=6)
EncodeWriteBufSize/512                     43.00 ± 5%       43.00 ± 0%       ~ (p=0.455 n=6)
EncodeWriteBufSize/1024                    41.00 ± 0%       41.00 ± 2%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096                    11.00 ± 9%       11.00 ± 9%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.120Ki ± 0%     4.121Ki ± 0%       ~ (p=0.472 n=6)
DecodeReadBufSize/512                    3.955Ki ± 0%     3.955Ki ± 0%       ~ (p=0.688 n=6)
DecodeReadBufSize/1024                   4.360Ki ± 0%     4.360Ki ± 0%       ~ (p=0.636 n=6)
DecodeReadBufSize/4096                   7.329Ki ± 0%     7.330Ki ± 0%       ~ (p=0.197 n=6)
NullableUnionPtrDecode                     0.000 ± 0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ± 0%       5.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ± 0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ± 0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ± 0%     1.562Ki ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.42Ki ± 0%     11.42Ki ± 0%       ~ (p=0.615 n=6)
ResolvedRecordDecode                       4.000 ± 0%       4.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        721.6Ki ± 0%     721.6Ki ± 0%       ~ (p=0.706 n=6)
LargeBlockDecode/long_array              784.1Ki ± 0%     784.1Ki ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ± 0%     2.292Mi ± 0%       ~ (p=0.407 n=6)
LargeBlockDecode/generic_array           2.295Mi ± 0%     2.295Mi ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ± 0%     4.565Mi ± 0%       ~ (p=0.656 n=6)
UnionConverterEncoderBuild/2             8.053Ki ± 0%     8.071Ki ± 1%       ~ (p=0.223 n=6)
UnionConverterEncoderBuild/32            8.163Ki ± 0%     8.133Ki ± 0%       ~ (p=0.041 n=6)
UnionGenericDecode                       1.253Ki ± 0%     1.253Ki ± 0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ± 0%       25.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       915.0 ± 0%       915.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered       112.0 ± 0%       112.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     899.0 ± 0%       899.0 ± 0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.777Ki ± 0%     3.777Ki ± 0%       ~ (p=0.121 n=6)
SchemaParse                              39.93Ki ± 0%     39.94Ki ± 0%       ~ (p=0.258 n=6)
geomean                                               ²                 -0.02%               ²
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
LargeBlockDecode/record_array             52.50 ± 3%      53.50 ± 3%       ~ (p=0.407 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.656 n=6)
UnionConverterEncoderBuild/2              201.5 ± 0%      202.0 ± 0%       ~ (p=0.545 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                +0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.508M ± 1%       1.510M ± 1%       ~ (p=0.937 n=6)
ZstdEncodeDecodeLowEntropyLong        103.5k ± 1%       103.9k ± 1%       ~ (p=0.485 n=6)
ZstdEncodeDecodeHighEntropyLong       66.81k ± 1%       66.57k ± 2%       ~ (p=0.485 n=6)
geomean                               218.5k            218.6k       +0.04%

                                │    base.txt    │              head.txt               │
                                │      B/op      │     B/op       vs base              │
DeflateEncode                     103.12Ki ± 19%   97.60Ki ± 11%       ~ (p=0.424 n=6)
ZstdEncodeDecodeLowEntropyLong     29.05Ki ±  4%   28.66Ki ±  5%       ~ (p=0.669 n=6)
ZstdEncodeDecodeHighEntropyLong    34.37Ki ±  1%   34.47Ki ±  2%       ~ (p=0.699 n=6)
geomean                            46.87Ki         45.85Ki        -2.17%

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
Crc64/64KB             853.0k ± 0%       852.9k ± 0%       ~ (p=0.180 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.420 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.903 n=6)
Sum/BigEndian          53.35k ± 0%       53.36k ± 0%       ~ (p=0.900 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.589 n=6)
geomean                70.44k            70.44k       -0.00%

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
EncodeSmall              1.029k ± 0%       1.030k ± 0%       ~ (p=0.141 n=6)
EncodeRecord             1.287k ± 2%       1.289k ± 2%       ~ (p=0.818 n=6)
AppendEncodeSmall         862.6 ± 3%        862.3 ± 3%       ~ (p=0.413 n=6)
AppendEncodeRecord       1.106k ± 2%       1.105k ± 2%       ~ (p=0.485 n=6)
geomean                  1.060k            1.061k       +0.03%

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
