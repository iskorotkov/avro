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
ArrayEncode_Int32_1B/n=10                   1.659k ±  1%      1.662k ±  1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_1B/n=100                  3.277k ±  0%      3.271k ±  0%       ~ (p=0.065 n=6)
ArrayEncode_Int32_1B/n=1000                 21.90k ±  0%      21.87k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=10                   1.726k ±  1%      1.737k ±  1%       ~ (p=0.180 n=6)
ArrayEncode_Int32_2B/n=100                  3.922k ±  1%      3.926k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=1000                 28.35k ±  0%      28.35k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=10                 2.057k ±  0%      2.051k ±  1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=100                7.035k ±  0%      7.030k ±  0%       ~ (p=0.219 n=6)
ArrayEncode_Int32_Wide/n=1000               59.35k ±  0%      59.52k ±  0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_1B/n=10                   1.677k ±  3%      1.684k ±  2%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=100                  3.268k ±  0%      3.268k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=1000                 21.89k ±  0%      21.88k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=10                   1.726k ±  0%      1.724k ±  0%       ~ (p=0.420 n=6)
ArrayEncode_Int64_2B/n=100                  3.922k ±  0%      3.922k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=1000                 28.31k ±  0%      28.37k ±  0%       ~ (p=0.015 n=6)
ArrayEncode_Int64_Wide/n=10                 2.490k ±  0%      2.486k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=100                11.24k ±  0%      11.24k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=1000               101.0k ±  0%      101.1k ±  0%  +0.11% (p=0.009 n=6)
ArrayDecode_Int32_1B/n=10                   3.049k ±  1%      3.055k ±  4%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=100                  5.515k ±  0%      5.508k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=1000                 35.07k ±  1%      35.18k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=10                   3.166k ±  1%      3.173k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=100                  8.550k ±  1%      8.548k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=1000                 70.88k ±  0%      70.96k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=10                 3.465k ±  1%      3.452k ±  0%       ~ (p=0.180 n=6)
ArrayDecode_Int32_Wide/n=100                12.11k ±  0%      12.14k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int32_Wide/n=1000               111.4k ±  0%      111.4k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=10                   2.917k ±  0%      2.920k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=100                  5.538k ±  0%      5.555k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=1000                 34.60k ±  0%      34.63k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int64_2B/n=10                   3.331k ±  1%      3.341k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int64_2B/n=100                  8.704k ±  0%      8.724k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=1000                 73.29k ±  0%      73.30k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=10                 4.294k ±  1%      4.304k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=100                20.63k ±  0%      20.66k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=1000               196.1k ±  0%      195.7k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=10                    2.637k ±  0%      2.643k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=100                   4.478k ±  0%      4.478k ±  1%       ~ (p=0.974 n=6)
ArrayDecode_Float32/n=1000                  26.24k ±  1%      26.41k ±  1%       ~ (p=0.132 n=6)
ArrayDecode_Float64/n=10                    2.720k ±  1%      2.721k ±  2%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=100                   4.820k ±  1%      4.827k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=1000                  28.89k ±  1%      28.87k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=10                       2.908k ±  2%      2.905k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=100                      6.824k ±  1%      6.840k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=1000                     48.86k ±  1%      48.85k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_String/n=10                     4.660k ±  1%      4.651k ±  2%       ~ (p=0.937 n=6)
ArrayDecode_String/n=100                    20.20k ±  1%      20.18k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_String/n=1000                   182.8k ±  0%      182.8k ±  0%       ~ (p=0.937 n=6)
UnionMapEncode/long                         2.865k ±  4%      2.908k ±  6%       ~ (p=0.394 n=6)
UnionMapEncode/string                       2.650k ±  4%      2.600k ±  4%       ~ (p=0.310 n=6)
TypeConvertersDecode/hit                     572.3 ±  1%       574.3 ±  1%       ~ (p=0.240 n=6)
TypeConvertersDecode/miss                    428.8 ± 15%       428.7 ± 15%       ~ (p=0.426 n=6)
GenericDecodeWithConverter                  5.056k ±  2%      5.064k ±  1%       ~ (p=0.394 n=6)
NullableUnionConverterDecode/ptr            2.768k ±  1%      2.771k ±  1%       ~ (p=0.485 n=6)
NullableUnionConverterDecode/slice          2.707k ±  1%      2.696k ±  1%       ~ (p=0.132 n=6)
EmbeddedValDecode                           1.333k ±  0%      1.334k ±  2%       ~ (p=0.697 n=6)
EmbeddedPtrDecode                           1.344k ±  2%      1.345k ±  2%       ~ (p=1.000 n=6)
EmbeddedValEncode                           1.253k ±  8%      1.229k ±  2%       ~ (p=0.394 n=6)
EmbeddedPtrEncode                           1.232k ±  2%      1.245k ±  3%       ~ (p=0.091 n=6)
EnumArrayTextMarshalerEncode/10             5.068k ±  1%      5.034k ±  1%       ~ (p=0.394 n=6)
EnumArrayTextMarshalerEncode/100            36.87k ±  0%      36.85k ±  0%       ~ (p=0.310 n=6)
EnumArrayTextMarshalerEncode/1000           357.6k ±  0%      358.2k ±  0%       ~ (p=0.121 n=6)
EnumEncode/symbols=3/index=0                1.213k ±  6%      1.163k ±  5%       ~ (p=0.240 n=6)
EnumEncode/symbols=3/index=2                1.231k ±  6%      1.230k ±  4%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=0              1.142k ±  8%      1.141k ±  1%       ~ (p=0.937 n=6)
EnumEncode/symbols=100/index=99             5.391k ±  0%      5.391k ±  1%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10                 19.53k ±  3%      19.63k ±  1%       ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/100                167.6k ±  4%      173.5k ±  2%       ~ (p=0.026 n=6)
MapTextUnmarshalerDecode/1000               2.086M ±  4%      2.111M ±  3%       ~ (p=0.132 n=6)
MapTextMarshalerEncode/10                   9.286k ±  1%      9.300k ±  1%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/100                  69.04k ±  1%      69.01k ±  0%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/1000                 754.8k ±  0%      754.5k ±  1%       ~ (p=0.937 n=6)
MapTimeKeyEncode/10                         12.02k ±  2%      11.97k ±  1%       ~ (p=0.485 n=6)
MapTimeKeyEncode/100                        94.54k ±  0%      94.62k ±  0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/1000                       943.4k ±  0%      943.8k ±  0%       ~ (p=0.937 n=6)
SuperheroDecode                             3.915k ±  0%      3.903k ±  1%       ~ (p=0.589 n=6)
SuperheroEncode                             3.241k ±  1%      3.253k ±  1%       ~ (p=0.093 n=6)
PartialSuperheroDecode                      1.688k ±  2%      1.685k ±  3%       ~ (p=0.669 n=6)
SuperheroGenericDecode                      40.62k ±  2%      40.69k ±  1%       ~ (p=0.937 n=6)
SuperheroReadNext                           15.51k ±  3%      15.40k ±  2%       ~ (p=0.937 n=6)
SuperheroGenericEncode                      30.51k ±  1%      30.49k ±  1%       ~ (p=0.937 n=6)
SuperheroWriteFlush                         2.830k ±  1%      2.842k ±  1%       ~ (p=0.290 n=6)
MapDecode/n=10                              41.45k ±  1%      41.45k ±  1%       ~ (p=1.000 n=6)
MapDecode/n=50                              182.0k ±  1%      182.0k ±  1%       ~ (p=0.937 n=6)
MapDecode/n=200                             811.2k ±  1%      810.3k ±  0%       ~ (p=0.589 n=6)
MapGenericDecode/n=10                       126.0k ±  2%      124.2k ±  2%       ~ (p=0.180 n=6)
MapGenericDecode/n=50                       573.5k ±  1%      571.2k ±  1%       ~ (p=0.310 n=6)
MapGenericDecode/n=200                      2.356M ±  1%      2.343M ±  1%       ~ (p=0.394 n=6)
DecodeSlabSize/128                          69.60k ±  0%      69.60k ±  0%       ~ (p=0.937 n=6)
DecodeSlabSize/512                          65.46k ±  0%      65.50k ±  1%       ~ (p=0.937 n=6)
DecodeSlabSize/1024                         64.85k ±  0%      64.86k ±  0%       ~ (p=0.589 n=6)
DecodeSlabSize/4096                         64.59k ±  0%      64.50k ±  0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/128                      49.59k ±  0%      49.59k ±  0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/512                      49.33k ±  0%      49.33k ±  0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/1024                     49.33k ±  0%      49.33k ±  0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/4096                     49.31k ±  0%      49.30k ±  0%       ~ (p=0.240 n=6)
DecodeReadBufSize/128                       77.16k ±  0%      77.14k ±  0%       ~ (p=0.699 n=6)
DecodeReadBufSize/512                       69.30k ±  0%      69.34k ±  1%       ~ (p=0.589 n=6)
DecodeReadBufSize/1024                      67.93k ±  0%      67.94k ±  0%       ~ (p=0.937 n=6)
DecodeReadBufSize/4096                      67.76k ±  1%      67.80k ±  0%       ~ (p=0.699 n=6)
NullableUnionPtrDecode                       990.7 ±  2%       990.5 ±  3%       ~ (p=0.615 n=6)
NullableUnionSliceDecode                    1.117k ±  1%      1.108k ±  2%       ~ (p=0.677 n=6)
SkipUnionRecordDecode                       1.635k ±  1%      1.636k ±  2%       ~ (p=0.738 n=6)
SkipRecursiveUnionDecode                    5.199k ±  0%      5.210k ±  0%       ~ (p=0.167 n=6)
RecursiveRecordDecode                       75.39k ±  1%      75.31k ±  1%       ~ (p=0.818 n=6)
RecursiveArrayDecode                        243.6k ±  1%      244.2k ±  1%       ~ (p=0.132 n=6)
ResolvedRecordDecode                        1.881k ±  1%      1.869k ±  1%       ~ (p=0.258 n=6)
RecursiveReadNext                           2.474M ±  4%      2.553M ±  6%       ~ (p=0.065 n=6)
LargeBlockDecode/long_array                 2.593M ±  0%      2.596M ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=0.485 n=6)
LargeBlockDecode/generic_array              83.38M ±  0%      83.44M ±  0%       ~ (p=0.310 n=6)
LargeBlockDecode/map                        85.82M ±  0%      85.85M ±  0%       ~ (p=0.485 n=6)
UnionConverterEncoderBuild/2                85.66k ±  2%      84.70k ±  2%       ~ (p=0.485 n=6)
UnionConverterEncoderBuild/32               84.87k ±  2%      84.36k ±  1%       ~ (p=0.310 n=6)
UnionGenericDecode                          16.67k ±  1%      16.54k ±  1%       ~ (p=0.132 n=6)
UnionGenericEncode                          10.16k ±  3%      10.19k ±  3%       ~ (p=0.699 n=6)
UnionMapStructDecode                        13.36k ±  1%      13.32k ±  2%       ~ (p=0.818 n=6)
UnionResolvedStructDecode/registered        3.837k ±  0%      3.828k ±  1%       ~ (p=0.974 n=6)
UnionResolvedStructDecode/unregistered      12.59k ±  1%      12.57k ±  1%       ~ (p=0.937 n=6)
CodecBuildDisableCaching                    49.98k ±  1%      50.17k ±  3%       ~ (p=0.589 n=6)
SchemaParse                                 538.3k ±  1%      542.2k ±  1%       ~ (p=0.589 n=6)
geomean                                     19.67k            19.67k        +0.00%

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
ArrayDecode_Int32_1B/n=1000                829.0 ±  0%       829.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                847.0 ±  0%       847.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              860.0 ±  0%       861.0 ±  0%       ~ (p=0.361 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                849.5 ±  0%       851.0 ±  0%       ~ (p=0.165 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                887.5 ±  0%       890.0 ±  0%       ~ (p=0.385 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              973.5 ±  1%       972.5 ±  1%       ~ (p=0.784 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 827.0 ±  0%       827.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 851.5 ±  0%       850.0 ±  0%       ~ (p=0.600 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    817.0 ±  0%       817.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.399Ki ±  0%     9.399Ki ±  0%       ~ (p=0.764 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ±  0%       414.0 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  1%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.337Ki ±  0%     4.335Ki ±  0%       ~ (p=0.232 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  5%       18.50 ±  3%       ~ (p=0.545 n=6)
MapTextUnmarshalerDecode/10                644.5 ±  0%       644.0 ±  0%       ~ (p=0.697 n=6)
MapTextUnmarshalerDecode/100             4.888Ki ±  0%     4.881Ki ±  0%       ~ (p=0.236 n=6)
MapTextUnmarshalerDecode/1000            96.82Ki ±  0%     96.82Ki ±  0%       ~ (p=0.455 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.19Ki ±  0%     15.19Ki ±  1%       ~ (p=0.766 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.497Ki ±  0%     2.497Ki ±  0%       ~ (p=0.636 n=6)
MapTimeKeyEncode/1000                    29.91Ki ±  1%     29.76Ki ±  1%       ~ (p=0.697 n=6)
SuperheroDecode                            49.50 ±  1%       49.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    10.000 ± 10%       9.000 ± 11%       ~ (p=0.567 n=6)
SuperheroGenericDecode                   2.006Ki ±  0%     2.006Ki ±  0%       ~ (p=0.468 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.732Ki ±  0%     2.732Ki ±  0%       ~ (p=0.994 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.736 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.62Ki ±  0%       ~ (p=0.364 n=6)
MapGenericDecode/n=10                    7.758Ki ±  0%     7.758Ki ±  0%       ~ (p=0.634 n=6)
MapGenericDecode/n=50                    34.13Ki ±  0%     34.13Ki ±  0%       ~ (p=0.716 n=6)
MapGenericDecode/n=200                   149.4Ki ±  0%     149.6Ki ±  0%       ~ (p=0.113 n=6)
DecodeSlabSize/128                       3.167Ki ±  0%     3.167Ki ±  0%       ~ (p=0.108 n=6)
DecodeSlabSize/512                       2.667Ki ±  0%     2.669Ki ±  0%       ~ (p=0.214 n=6)
DecodeSlabSize/1024                      2.601Ki ±  0%     2.602Ki ±  0%       ~ (p=0.450 n=6)
DecodeSlabSize/4096                      2.599Ki ±  1%     2.598Ki ±  0%       ~ (p=0.848 n=6)
EncodeWriteBufSize/128                     48.50 ±  5%       48.00 ± 10%       ~ (p=0.742 n=6)
EncodeWriteBufSize/512                     38.00 ±  5%       38.50 ±  4%       ~ (p=0.498 n=6)
EncodeWriteBufSize/1024                    36.00 ±  3%       36.50 ±  7%       ~ (p=0.489 n=6)
EncodeWriteBufSize/4096                    9.500 ±  5%       9.000 ±  0%       ~ (p=0.182 n=6)
DecodeReadBufSize/128                    4.116Ki ±  0%     4.116Ki ±  0%       ~ (p=0.680 n=6)
DecodeReadBufSize/512                    3.951Ki ±  0%     3.952Ki ±  0%       ~ (p=0.364 n=6)
DecodeReadBufSize/1024                   4.356Ki ±  0%     4.357Ki ±  0%       ~ (p=0.210 n=6)
DecodeReadBufSize/4096                   7.327Ki ±  0%     7.326Ki ±  0%       ~ (p=0.307 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.000 ± 50%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.41Ki ±  0%     11.41Ki ±  0%       ~ (p=0.829 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.779 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.695 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.706 n=6)
UnionConverterEncoderBuild/2             8.067Ki ±  0%     8.049Ki ±  0%       ~ (p=0.145 n=6)
UnionConverterEncoderBuild/32            8.142Ki ±  0%     8.144Ki ±  0%       ~ (p=0.851 n=6)
UnionGenericDecode                       1.252Ki ±  0%     1.252Ki ±  0%       ~ (p=0.864 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       915.0 ±  0%       914.5 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     898.0 ±  0%       898.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.775Ki ±  0%     3.775Ki ±  0%       ~ (p=0.455 n=6)
SchemaParse                              39.94Ki ±  0%     39.93Ki ±  0%       ~ (p=0.509 n=6)
geomean                                                ²                  -0.15%               ²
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
LargeBlockDecode/record_array             53.00 ± 4%      52.50 ± 3%       ~ (p=0.695 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.706 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      201.0 ± 0%       ~ (p=0.242 n=6)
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
DeflateEncode                         1.508M ± 1%       1.514M ± 1%       ~ (p=0.485 n=6)
ZstdEncodeDecodeLowEntropyLong        103.2k ± 1%       103.8k ± 1%       ~ (p=0.818 n=6)
ZstdEncodeDecodeHighEntropyLong       67.14k ± 2%       66.88k ± 1%       ~ (p=0.589 n=6)
geomean                               218.6k            219.0k       +0.18%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     88.77Ki ± 10%   88.77Ki ± 10%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    26.67Ki ±  2%   27.21Ki ±  3%       ~ (p=0.143 n=6)
ZstdEncodeDecodeHighEntropyLong   34.31Ki ±  1%   34.07Ki ±  2%       ~ (p=0.310 n=6)
geomean                           43.31Ki         43.50Ki        +0.43%

                                │  base.txt   │              head.txt               │
                                │  allocs/op  │  allocs/op   vs base                │
DeflateEncode                     3.000 ± 33%   3.000 ± 33%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           2.621         2.621        +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.0k ± 0%       852.9k ± 0%       ~ (p=0.818 n=6)
Crc64/4KB              53.36k ± 0%       53.35k ± 0%       ~ (p=0.026 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.818 n=6)
Sum/BigEndian          53.34k ± 0%       53.34k ± 0%       ~ (p=1.000 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.818 n=6)
geomean                70.44k            70.43k       -0.00%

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
