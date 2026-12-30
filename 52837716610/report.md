## Benchmark report

**No change over 4%**

`9921cca` (base) vs `6c76a30` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                  │    base.txt     │               head.txt                │
                                  │ instructions/op │ instructions/op  vs base              │
ArrayEncode_Int32_1B/n=10              1.679k ±  2%       1.664k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int32_1B/n=100             3.268k ±  0%       3.277k ± 0%       ~ (p=0.132 n=6)
ArrayEncode_Int32_1B/n=1000            21.88k ±  0%       21.89k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=10              1.735k ±  1%       1.732k ± 1%       ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=100             3.926k ±  0%       3.924k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=1000            28.38k ±  0%       28.40k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=10            2.047k ±  0%       2.059k ± 1%       ~ (p=0.084 n=6)
ArrayEncode_Int32_Wide/n=100           7.046k ±  0%       7.040k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_Wide/n=1000          59.51k ±  0%       59.48k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=10              1.694k ±  3%       1.677k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int64_1B/n=100             3.259k ±  1%       3.261k ± 0%       ~ (p=0.905 n=6)
ArrayEncode_Int64_1B/n=1000            21.90k ±  0%       21.88k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_2B/n=10              1.724k ±  2%       1.733k ± 1%       ~ (p=0.240 n=6)
ArrayEncode_Int64_2B/n=100             3.925k ±  0%       3.925k ± 0%       ~ (p=0.851 n=6)
ArrayEncode_Int64_2B/n=1000            28.34k ±  0%       28.34k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=10            2.491k ±  0%       2.486k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=100           11.24k ±  0%       11.26k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=1000          101.1k ±  0%       101.0k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=10              3.088k ±  3%       3.093k ± 2%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=100             5.522k ±  0%       5.518k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=1000            35.21k ±  0%       35.21k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=10              3.175k ±  1%       3.166k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=100             8.545k ±  0%       8.563k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int32_2B/n=1000            70.67k ±  1%       71.03k ± 0%       ~ (p=0.026 n=6)
ArrayDecode_Int32_Wide/n=10            3.459k ±  1%       3.463k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=100           12.14k ±  0%       12.10k ± 0%       ~ (p=0.026 n=6)
ArrayDecode_Int32_Wide/n=1000          111.4k ±  0%       111.6k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Int64_1B/n=10              2.929k ±  5%       2.914k ± 3%       ~ (p=0.132 n=6)
ArrayDecode_Int64_1B/n=100             5.524k ±  0%       5.523k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=1000            34.63k ±  1%       34.61k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=10              3.344k ±  1%       3.344k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=100             8.715k ±  1%       8.708k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=1000            73.18k ±  0%       73.37k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=10            4.286k ±  0%       4.296k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Int64_Wide/n=100           20.64k ±  0%       20.63k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=1000          196.4k ±  0%       196.4k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10               2.649k ±  1%       2.637k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Float32/n=100              4.446k ±  1%       4.472k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Float32/n=1000             26.33k ±  1%       26.38k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=10               2.733k ±  0%       2.739k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=100              4.819k ±  1%       4.801k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=1000             28.97k ±  1%       29.04k ± 1%       ~ (p=0.368 n=6)
ArrayDecode_Bool/n=10                  2.906k ±  1%       2.923k ± 1%       ~ (p=0.193 n=6)
ArrayDecode_Bool/n=100                 6.826k ±  1%       6.821k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=1000                48.95k ±  1%       48.72k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_String/n=10                4.628k ±  1%       4.606k ± 2%       ~ (p=0.818 n=6)
ArrayDecode_String/n=100               20.22k ±  1%       20.14k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_String/n=1000              183.2k ±  1%       182.5k ± 1%       ~ (p=0.394 n=6)
EmbeddedValDecode                      1.352k ±  2%       1.337k ± 2%       ~ (p=0.251 n=6)
EmbeddedPtrDecode                      1.373k ±  2%       1.366k ± 2%       ~ (p=0.394 n=6)
EmbeddedValEncode                      1.248k ±  6%       1.277k ± 3%       ~ (p=0.589 n=6)
EmbeddedPtrEncode                      1.232k ±  0%       1.233k ± 2%       ~ (p=0.022 n=6)
EnumArrayTextMarshalerEncode/10        5.075k ±  1%       5.066k ± 1%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/100       36.88k ±  0%       36.88k ± 0%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/1000      358.3k ±  0%       358.0k ± 0%       ~ (p=0.240 n=6)
EnumEncode/symbols=3/index=0           1.214k ±  3%       1.183k ± 5%       ~ (p=0.093 n=6)
EnumEncode/symbols=3/index=2           1.236k ±  7%       1.222k ± 4%       ~ (p=0.240 n=6)
EnumEncode/symbols=100/index=0         1.136k ± 10%       1.133k ± 2%       ~ (p=0.009 n=6)
EnumEncode/symbols=100/index=99        5.408k ±  2%       5.385k ± 0%       ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/10            19.72k ±  1%       19.94k ± 2%       ~ (p=0.041 n=6)
MapTextUnmarshalerDecode/100           173.6k ±  5%       173.6k ± 3%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/1000          2.124M ±  3%       2.123M ± 2%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/10              9.359k ±  2%       9.323k ± 1%       ~ (p=0.310 n=6)
MapTextMarshalerEncode/100             69.06k ±  0%       69.11k ± 0%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/1000            756.0k ±  1%       754.4k ± 1%       ~ (p=0.310 n=6)
MapTimeKeyEncode/10                    11.94k ±  2%       11.98k ± 1%       ~ (p=0.589 n=6)
MapTimeKeyEncode/100                   94.67k ±  0%       94.81k ± 1%       ~ (p=0.240 n=6)
MapTimeKeyEncode/1000                  944.9k ±  1%       945.0k ± 0%       ~ (p=0.818 n=6)
SuperheroDecode                        3.941k ±  1%       3.939k ± 1%       ~ (p=0.732 n=6)
SuperheroEncode                        3.238k ±  1%       3.252k ± 1%       ~ (p=0.310 n=6)
PartialSuperheroDecode                 1.688k ±  1%       1.687k ± 1%       ~ (p=0.496 n=6)
SuperheroGenericDecode                 41.08k ±  2%       41.87k ± 3%       ~ (p=0.240 n=6)
SuperheroReadNext                      15.47k ±  2%       15.54k ± 3%       ~ (p=0.310 n=6)
SuperheroGenericEncode                 5.097k ±  1%       5.056k ± 2%       ~ (p=0.310 n=6)
SuperheroWriteFlush                    2.827k ±  1%       2.834k ± 1%       ~ (p=0.513 n=6)
MapDecode/n=10                         41.63k ±  1%       41.78k ± 0%       ~ (p=0.093 n=6)
MapDecode/n=50                         181.5k ±  1%       181.9k ± 1%       ~ (p=0.485 n=6)
MapDecode/n=200                        811.2k ±  1%       812.3k ± 1%       ~ (p=0.589 n=6)
MapGenericDecode/n=10                  125.5k ±  2%       123.9k ± 2%       ~ (p=0.132 n=6)
MapGenericDecode/n=50                  567.7k ±  1%       567.5k ± 2%       ~ (p=0.818 n=6)
MapGenericDecode/n=200                 2.345M ±  1%       2.333M ± 0%       ~ (p=0.132 n=6)
DecodeSlabSize/128                     69.98k ±  0%       69.82k ± 0%       ~ (p=0.093 n=6)
DecodeSlabSize/512                     65.54k ±  0%       65.52k ± 1%       ~ (p=0.937 n=6)
DecodeSlabSize/1024                    65.00k ±  0%       64.90k ± 1%       ~ (p=0.394 n=6)
DecodeSlabSize/4096                    64.83k ±  0%       64.65k ± 0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/128                 49.80k ±  0%       49.78k ± 0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/512                 49.45k ±  0%       49.41k ± 0%       ~ (p=0.041 n=6)
EncodeWriteBufSize/1024                49.40k ±  0%       49.40k ± 0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/4096                49.39k ±  0%       49.38k ± 0%       ~ (p=0.093 n=6)
DecodeReadBufSize/128                  77.48k ±  0%       77.24k ± 1%       ~ (p=0.240 n=6)
DecodeReadBufSize/512                  69.53k ±  1%       69.45k ± 1%       ~ (p=0.699 n=6)
DecodeReadBufSize/1024                 68.09k ±  0%       68.11k ± 0%       ~ (p=0.589 n=6)
DecodeReadBufSize/4096                 67.92k ±  1%       67.67k ± 1%       ~ (p=0.132 n=6)
NullableUnionPtrDecode                  992.2 ±  0%        980.0 ± 4%       ~ (p=0.266 n=6)
NullableUnionSliceDecode               1.132k ±  2%       1.121k ± 3%       ~ (p=0.937 n=6)
SkipUnionRecordDecode                  1.638k ±  1%       1.637k ± 1%       ~ (p=0.814 n=6)
SkipRecursiveUnionDecode               5.202k ±  0%       5.220k ± 0%       ~ (p=0.180 n=6)
RecursiveRecordDecode                  75.15k ±  2%       75.85k ± 1%       ~ (p=0.132 n=6)
RecursiveReadNext                      2.463M ±  3%       2.475M ± 5%       ~ (p=0.699 n=6)
LargeBlockDecode/long_array            2.595M ±  1%       2.598M ± 0%       ~ (p=0.699 n=6)
LargeBlockDecode/record_array          28.23M ±  0%       28.23M ± 0%       ~ (p=0.240 n=6)
LargeBlockDecode/generic_array         83.33M ±  0%       83.40M ± 0%       ~ (p=0.026 n=6)
LargeBlockDecode/map                   85.78M ±  0%       85.74M ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2           84.93k ±  2%       84.44k ± 3%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32          85.37k ±  4%       85.32k ± 2%       ~ (p=0.699 n=6)
geomean                                22.45k             22.44k       -0.06%

                                  │    base.txt     │               head.txt                │
                                  │      B/op       │     B/op       vs base                │
ArrayEncode_Int32_1B/n=10             40.00 ±  0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100            136.0 ±  0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000         1.148Ki ±  0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10             48.00 ±  0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100            232.0 ±  0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000         2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10           72.00 ±  0%       72.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100          440.0 ±  0%       440.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000       4.023Ki ±  0%     4.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10             40.00 ±  0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100            136.0 ±  0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000         1.148Ki ±  0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10             48.00 ±  0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100            232.0 ±  0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000         2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10           120.0 ±  0%       120.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100          920.0 ±  0%       920.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000       8.023Ki ±  0%     8.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000           835.5 ±  1%       835.0 ±  0%       ~ (p=0.288 n=6)
ArrayDecode_Int32_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000           856.5 ±  0%       856.5 ±  0%       ~ (p=0.535 n=6)
ArrayDecode_Int32_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         874.0 ±  2%       878.5 ±  7%       ~ (p=0.550 n=6)
ArrayDecode_Int64_1B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           861.0 ±  1%       861.0 ±  0%       ~ (p=0.924 n=6)
ArrayDecode_Int64_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           911.5 ±  0%       910.0 ±  0%       ~ (p=0.071 n=6)
ArrayDecode_Int64_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000        1020.0 ±  0%      1024.0 ±  1%       ~ (p=0.173 n=6)
ArrayDecode_Float32/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            832.5 ±  0%       833.5 ±  1%       ~ (p=0.426 n=6)
ArrayDecode_Float64/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            862.5 ±  1%       864.5 ±  1%       ~ (p=0.472 n=6)
ArrayDecode_Bool/n=10                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               819.5 ±  0%       819.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10             1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000           9.559Ki ±  0%     9.559Ki ±  0%       ~ (p=1.000 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.00 ±  0%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.358Ki ±  0%     4.358Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99       19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10           645.5 ±  0%       645.0 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100        4.887Ki ±  0%     4.890Ki ±  0%       ~ (p=0.918 n=6)
MapTextUnmarshalerDecode/1000       96.80Ki ±  0%     96.79Ki ±  0%       ~ (p=0.697 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.53Ki ±  1%     15.40Ki ±  1%       ~ (p=0.141 n=6)
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                2.507Ki ±  0%     2.507Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000               31.54Ki ±  0%     31.54Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                       51.00 ±  2%       51.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                9.000 ± 11%       9.000 ± 11%       ~ (p=1.000 n=6)
SuperheroGenericDecode              2.019Ki ±  0%     2.021Ki ±  0%       ~ (p=0.584 n=6)
SuperheroReadNext                   1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=0.636 n=6)
SuperheroGenericEncode                82.00 ±  0%       82.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.737Ki ±  0%     2.738Ki ±  0%       ~ (p=0.680 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.851 n=6)
MapDecode/n=200                     54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10               7.768Ki ±  0%     7.766Ki ±  0%       ~ (p=0.675 n=6)
MapGenericDecode/n=50               34.13Ki ±  0%     34.13Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=200              149.5Ki ±  0%     149.6Ki ±  0%       ~ (p=0.545 n=6)
DecodeSlabSize/128                  3.179Ki ±  0%     3.179Ki ±  0%       ~ (p=0.407 n=6)
DecodeSlabSize/512                  2.679Ki ±  0%     2.679Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                 2.613Ki ±  0%     2.611Ki ±  0%       ~ (p=0.353 n=6)
DecodeSlabSize/4096                 2.614Ki ±  0%     2.609Ki ±  0%       ~ (p=0.623 n=6)
EncodeWriteBufSize/128                64.00 ±  5%       61.00 ± 11%       ~ (p=0.297 n=6)
EncodeWriteBufSize/512                51.50 ±  5%       49.00 ±  2%       ~ (p=0.039 n=6)
EncodeWriteBufSize/1024               47.00 ± 26%       47.00 ±  2%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096               12.00 ±  8%       12.00 ±  8%       ~ (p=1.000 n=6)
DecodeReadBufSize/128               4.128Ki ±  0%     4.129Ki ±  0%       ~ (p=0.232 n=6)
DecodeReadBufSize/512               3.962Ki ±  0%     3.963Ki ±  0%       ~ (p=0.563 n=6)
DecodeReadBufSize/1024              4.367Ki ±  0%     4.367Ki ±  0%       ~ (p=0.515 n=6)
DecodeReadBufSize/4096              7.336Ki ±  0%     7.336Ki ±  0%       ~ (p=0.489 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode               1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.485 n=6)
LargeBlockDecode/long_array         784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array       2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.994 n=6)
LargeBlockDecode/generic_array      2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.022 n=6)
UnionConverterEncoderBuild/2        8.042Ki ±  0%     8.063Ki ±  1%       ~ (p=0.310 n=6)
UnionConverterEncoderBuild/32       8.117Ki ±  1%     8.124Ki ±  0%       ~ (p=0.615 n=6)
geomean                                           ²                  -0.09%               ²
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
SuperheroReadNext                    28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode               3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                       56.00 ± 0%      56.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                       218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                      830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                176.0 ± 0%      176.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200              3.040k ± 0%     3.040k ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                   25.00 ± 0%      25.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                   6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                  3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                  1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024              0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096              0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                29.00 ± 0%      29.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                11.00 ± 9%      11.00 ± 9%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024               8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096               7.000 ± 0%      7.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode             0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode             0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array        52.50 ± 3%      52.50 ± 3%       ~ (p=0.994 n=6)
LargeBlockDecode/generic_array      100.0k ± 0%     100.0k ± 0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                100.8k ± 0%     100.8k ± 0%       ~ (p=0.022 n=6)
UnionConverterEncoderBuild/2         201.5 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32        202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                         ²                +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.507M ± 1%       1.507M ± 1%       ~ (p=0.937 n=6)
ZstdEncodeDecodeLowEntropyLong        103.5k ± 1%       103.7k ± 1%       ~ (p=1.000 n=6)
ZstdEncodeDecodeHighEntropyLong       67.12k ± 1%       67.30k ± 2%       ~ (p=0.589 n=6)
geomean                               218.8k            219.1k       +0.13%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     122.8Ki ± 12%   122.8Ki ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    29.79Ki ±  7%   30.00Ki ± 5%       ~ (p=0.087 n=6)
ZstdEncodeDecodeHighEntropyLong   34.83Ki ±  2%   34.71Ki ± 2%       ~ (p=0.394 n=6)
geomean                           50.33Ki         50.38Ki       +0.12%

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
Crc64/64KB             853.0k ± 0%       853.0k ± 0%       ~ (p=0.937 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.240 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.126 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.145 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.818 n=6)
geomean                70.45k            70.44k       -0.00%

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
