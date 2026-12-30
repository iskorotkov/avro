## Benchmark report

**No change over 5%**

`ddf0165` (base) vs `d8028bb` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Xeon(R) 6973P-C
                                         │   base.txt   │               head.txt               │
                                         │    sec/op    │    sec/op      vs base               │
ArrayEncode_Int32_1B/n=10-4                96.89n ±  2%    98.25n ±  2%       ~ (p=0.240 n=20)
ArrayEncode_Int32_1B/n=100-4               178.7n ±  1%    181.9n ±  1%       ~ (p=0.060 n=20)
ArrayEncode_Int32_1B/n=1000-4              1.074µ ±  1%    1.079µ ±  1%       ~ (p=0.606 n=20)
ArrayEncode_Int32_2B/n=10-4                98.61n ±  1%   100.25n ±  2%       ~ (p=0.028 n=20)
ArrayEncode_Int32_2B/n=100-4               213.3n ±  2%    212.1n ±  2%       ~ (p=0.963 n=20)
ArrayEncode_Int32_2B/n=1000-4              1.482µ ±  2%    1.496µ ±  3%       ~ (p=0.449 n=20)
ArrayEncode_Int32_Wide/n=10-4              133.7n ±  2%    133.5n ±  1%       ~ (p=0.857 n=20)
ArrayEncode_Int32_Wide/n=100-4             385.4n ±  1%    388.6n ±  2%       ~ (p=0.134 n=20)
ArrayEncode_Int32_Wide/n=1000-4            3.177µ ±  2%    3.206µ ±  1%       ~ (p=0.899 n=20)
ArrayEncode_Int64_1B/n=10-4                95.36n ±  1%    94.27n ±  2%       ~ (p=0.565 n=20)
ArrayEncode_Int64_1B/n=100-4               179.8n ±  1%    181.7n ±  1%       ~ (p=0.018 n=20)
ArrayEncode_Int64_1B/n=1000-4              1.083µ ±  1%    1.101µ ±  2%       ~ (p=0.082 n=20)
ArrayEncode_Int64_2B/n=10-4                98.98n ±  3%   100.20n ±  2%       ~ (p=0.037 n=20)
ArrayEncode_Int64_2B/n=100-4               213.8n ±  1%    216.1n ±  2%       ~ (p=0.113 n=20)
ArrayEncode_Int64_2B/n=1000-4              1.487µ ±  1%    1.502µ ±  2%       ~ (p=0.324 n=20)
ArrayEncode_Int64_Wide/n=10-4              157.8n ±  2%    159.1n ±  2%       ~ (p=0.569 n=20)
ArrayEncode_Int64_Wide/n=100-4             782.2n ± 18%    760.6n ± 15%       ~ (p=0.784 n=20)
ArrayEncode_Int64_Wide/n=1000-4            6.397µ ±  9%    6.325µ ±  8%       ~ (p=0.698 n=20)
ArrayDecode_Int32_1B/n=10-4                290.2n ±  3%    291.4n ±  4%       ~ (p=0.678 n=20)
ArrayDecode_Int32_1B/n=100-4               368.9n ±  1%    370.1n ±  1%       ~ (p=0.516 n=20)
ArrayDecode_Int32_1B/n=1000-4              1.527µ ±  1%    1.527µ ±  3%       ~ (p=0.774 n=20)
ArrayDecode_Int32_2B/n=10-4                294.4n ±  3%    290.8n ±  3%       ~ (p=0.867 n=20)
ArrayDecode_Int32_2B/n=100-4               488.2n ±  1%    482.2n ±  1%       ~ (p=0.417 n=20)
ArrayDecode_Int32_2B/n=1000-4              2.982µ ±  1%    2.974µ ±  1%       ~ (p=0.774 n=20)
ArrayDecode_Int32_Wide/n=10-4              300.7n ±  2%    303.2n ±  1%       ~ (p=0.414 n=20)
ArrayDecode_Int32_Wide/n=100-4             624.8n ±  2%    633.0n ±  1%       ~ (p=0.457 n=20)
ArrayDecode_Int32_Wide/n=1000-4            4.735µ ±  1%    4.751µ ±  1%       ~ (p=0.425 n=20)
ArrayDecode_Int64_1B/n=10-4                290.9n ±  2%    300.0n ±  1%  +3.13% (p=0.001 n=20)
ArrayDecode_Int64_1B/n=100-4               371.8n ±  2%    371.2n ±  2%       ~ (p=0.925 n=20)
ArrayDecode_Int64_1B/n=1000-4              1.502µ ±  1%    1.498µ ±  2%       ~ (p=0.899 n=20)
ArrayDecode_Int64_2B/n=10-4                301.8n ±  2%    300.1n ±  3%       ~ (p=0.995 n=20)
ArrayDecode_Int64_2B/n=100-4               494.3n ±  1%    495.5n ±  2%       ~ (p=0.387 n=20)
ArrayDecode_Int64_2B/n=1000-4              3.079µ ±  2%    3.037µ ±  1%       ~ (p=0.194 n=20)
ArrayDecode_Int64_Wide/n=10-4              333.6n ±  2%    336.8n ±  3%       ~ (p=0.620 n=20)
ArrayDecode_Int64_Wide/n=100-4             973.5n ±  2%    984.8n ±  1%       ~ (p=0.091 n=20)
ArrayDecode_Int64_Wide/n=1000-4            7.987µ ±  1%    8.090µ ±  1%       ~ (p=0.030 n=20)
ArrayDecode_Float32/n=10-4                 269.9n ±  3%    269.7n ±  2%       ~ (p=0.713 n=20)
ArrayDecode_Float32/n=100-4                356.6n ±  2%    356.9n ±  4%       ~ (p=0.868 n=20)
ArrayDecode_Float32/n=1000-4               1.484µ ±  2%    1.485µ ±  5%       ~ (p=0.551 n=20)
ArrayDecode_Float64/n=10-4                 282.7n ±  3%    279.6n ±  2%       ~ (p=0.253 n=20)
ArrayDecode_Float64/n=100-4                397.6n ±  2%    400.1n ±  3%       ~ (p=0.846 n=20)
ArrayDecode_Float64/n=1000-4               1.929µ ±  1%    1.913µ ±  2%       ~ (p=0.425 n=20)
ArrayDecode_Bool/n=10-4                    292.6n ±  2%    291.6n ±  5%       ~ (p=0.805 n=20)
ArrayDecode_Bool/n=100-4                   433.0n ±  3%    436.4n ±  4%       ~ (p=0.962 n=20)
ArrayDecode_Bool/n=1000-4                  2.194µ ±  2%    2.193µ ±  3%       ~ (p=0.909 n=20)
ArrayDecode_String/n=10-4                  544.5n ±  3%    552.0n ±  4%       ~ (p=0.758 n=20)
ArrayDecode_String/n=100-4                 1.161µ ±  1%    1.157µ ±  1%       ~ (p=0.805 n=20)
ArrayDecode_String/n=1000-4                9.319µ ±  1%    9.409µ ±  3%       ~ (p=0.121 n=20)
UnionMapEncode/long-4                      168.2n ±  2%    168.8n ±  1%       ~ (p=0.372 n=20)
UnionMapEncode/string-4                    167.9n ±  2%    169.3n ±  2%       ~ (p=0.365 n=20)
TypeConvertersDecode/hit-4                 26.91n ±  5%    27.57n ±  3%       ~ (p=0.108 n=20)
TypeConvertersDecode/miss-4                20.73n ±  5%    21.13n ±  4%       ~ (p=0.414 n=20)
GenericDecodeWithConverter-4               389.9n ±  2%    393.8n ±  1%       ~ (p=0.410 n=20)
NullableUnionConverterDecode/ptr-4         174.2n ±  1%    173.8n ±  1%       ~ (p=0.804 n=20)
NullableUnionConverterDecode/slice-4       162.3n ±  3%    162.0n ±  2%       ~ (p=0.733 n=20)
EmbeddedValDecode-4                        70.66n ±  4%    71.68n ±  1%       ~ (p=0.102 n=20)
EmbeddedPtrDecode-4                        70.86n ±  3%    71.06n ±  3%       ~ (p=0.862 n=20)
EmbeddedValEncode-4                        71.38n ±  1%    72.97n ±  2%       ~ (p=0.068 n=20)
EmbeddedPtrEncode-4                        72.11n ±  2%    71.14n ±  4%       ~ (p=0.525 n=20)
EnumArrayTextMarshalerEncode/10-4          304.9n ±  2%    304.8n ±  2%       ~ (p=0.758 n=20)
EnumArrayTextMarshalerEncode/100-4         2.374µ ±  1%    2.374µ ±  2%       ~ (p=0.846 n=20)
EnumArrayTextMarshalerEncode/1000-4        23.28µ ±  2%    22.99µ ±  3%       ~ (p=0.461 n=20)
EnumEncode/symbols=3/index=0-4             66.65n ±  2%    65.94n ±  5%       ~ (p=0.625 n=20)
EnumEncode/symbols=3/index=2-4             68.85n ±  2%    68.62n ±  4%       ~ (p=0.841 n=20)
EnumEncode/symbols=100/index=0-4           63.27n ±  3%    62.84n ±  2%       ~ (p=0.779 n=20)
EnumEncode/symbols=100/index=99-4          259.0n ±  1%    258.6n ±  2%       ~ (p=0.683 n=20)
MapTextUnmarshalerDecode/10-4              1.280µ ±  2%    1.291µ ±  3%       ~ (p=0.499 n=20)
MapTextUnmarshalerDecode/100-4             11.03µ ±  2%    11.33µ ±  4%       ~ (p=0.268 n=20)
MapTextUnmarshalerDecode/1000-4            136.8µ ±  2%    137.6µ ±  3%       ~ (p=0.602 n=20)
MapTextMarshalerEncode/10-4                649.3n ±  4%    678.1n ±  5%       ~ (p=0.081 n=20)
MapTextMarshalerEncode/100-4               4.382µ ±  2%    4.299µ ±  4%       ~ (p=0.301 n=20)
MapTextMarshalerEncode/1000-4              45.58µ ±  3%    45.48µ ±  4%       ~ (p=0.547 n=20)
MapTimeKeyEncode/10-4                      779.9n ±  2%    786.3n ±  3%       ~ (p=0.201 n=20)
MapTimeKeyEncode/100-4                     5.425µ ±  2%    5.399µ ±  2%       ~ (p=0.857 n=20)
MapTimeKeyEncode/1000-4                    49.59µ ±  3%    50.72µ ±  7%       ~ (p=0.718 n=20)
SuperheroDecode-4                          204.2n ±  3%    201.8n ± 11%       ~ (p=0.597 n=20)
SuperheroEncode-4                          185.8n ±  2%    188.1n ±  6%       ~ (p=0.317 n=20)
PartialSuperheroDecode-4                   86.47n ±  5%    88.51n ±  7%       ~ (p=0.234 n=20)
SuperheroGenericDecode-4                   2.705µ ±  1%    2.727µ ±  7%       ~ (p=0.122 n=20)
SuperheroReadNext-4                        1.153µ ±  2%    1.168µ ±  2%       ~ (p=0.110 n=20)
SuperheroGenericEncode-4                   1.565µ ±  2%    1.587µ ±  3%       ~ (p=0.110 n=20)
SuperheroWriteFlush-4                      134.2n ±  3%    132.9n ±  4%       ~ (p=0.973 n=20)
MapDecode/n=10-4                           2.764µ ±  1%    2.780µ ±  2%       ~ (p=0.163 n=20)
MapDecode/n=50-4                           11.15µ ±  3%    11.24µ ±  5%       ~ (p=0.327 n=20)
MapDecode/n=200-4                          51.87µ ±  2%    51.65µ ±  1%       ~ (p=0.718 n=20)
MapGenericDecode/n=10-4                    8.461µ ±  3%    8.681µ ±  2%       ~ (p=0.091 n=20)
MapGenericDecode/n=50-4                    37.36µ ±  2%    37.38µ ±  2%       ~ (p=0.862 n=20)
MapGenericDecode/n=200-4                   156.8µ ±  2%    158.2µ ±  2%       ~ (p=0.461 n=20)
DecodeSlabSize/128-4                       3.533µ ±  2%    3.534µ ±  3%       ~ (p=0.794 n=20)
DecodeSlabSize/512-4                       3.219µ ±  1%    3.247µ ±  3%       ~ (p=0.625 n=20)
DecodeSlabSize/1024-4                      3.088µ ±  2%    3.108µ ±  5%       ~ (p=0.445 n=20)
DecodeSlabSize/4096-4                      3.142µ ±  2%    3.101µ ±  2%       ~ (p=0.324 n=20)
EncodeWriteBufSize/128-4                   2.248µ ±  4%    2.214µ ±  4%       ~ (p=0.878 n=20)
EncodeWriteBufSize/512-4                   2.252µ ±  4%    2.198µ ±  4%       ~ (p=0.644 n=20)
EncodeWriteBufSize/1024-4                  2.214µ ±  5%    2.197µ ±  5%       ~ (p=0.805 n=20)
EncodeWriteBufSize/4096-4                  2.222µ ±  4%    2.197µ ±  4%       ~ (p=0.857 n=20)
DecodeReadBufSize/128-4                    4.542µ ±  3%    4.548µ ±  2%       ~ (p=0.551 n=20)
DecodeReadBufSize/512-4                    3.678µ ±  3%    3.714µ ±  3%       ~ (p=0.380 n=20)
DecodeReadBufSize/1024-4                   3.686µ ±  3%    3.634µ ±  2%       ~ (p=0.931 n=20)
DecodeReadBufSize/4096-4                   4.199µ ±  2%    4.176µ ±  2%       ~ (p=0.743 n=20)
NullableUnionPtrDecode-4                   58.52n ±  3%    58.82n ±  3%       ~ (p=0.640 n=20)
NullableUnionSliceDecode-4                 65.08n ±  1%    64.77n ±  3%       ~ (p=0.779 n=20)
SkipUnionRecordDecode-4                    80.38n ±  2%    80.71n ±  2%       ~ (p=0.529 n=20)
SkipRecursiveUnionDecode-4                 250.0n ±  3%    248.3n ±  3%       ~ (p=0.606 n=20)
RecursiveRecordDecode-4                    3.898µ ±  1%    3.979µ ±  2%       ~ (p=0.017 n=20)
RecursiveArrayDecode-4                     13.91µ ±  2%    14.05µ ±  3%       ~ (p=0.172 n=20)
ResolvedRecordDecode-4                     106.7n ±  1%    106.6n ±  2%       ~ (p=0.402 n=20)
RecursiveReadNext-4                        342.5µ ±  4%    344.7µ ±  4%       ~ (p=0.602 n=20)
LargeBlockDecode/long_array-4              238.8µ ±  5%    239.6µ ±  5%       ~ (p=0.841 n=20)
LargeBlockDecode/record_array-4            1.712m ±  5%    1.674m ±  5%       ~ (p=0.718 n=20)
LargeBlockDecode/generic_array-4           4.615m ±  4%    4.503m ±  6%       ~ (p=0.383 n=20)
LargeBlockDecode/map-4                     9.546m ±  6%    9.381m ±  5%       ~ (p=0.820 n=20)
UnionConverterEncoderBuild/2-4             9.619µ ±  2%    9.463µ ±  2%       ~ (p=0.369 n=20)
UnionConverterEncoderBuild/32-4            9.504µ ±  1%    9.535µ ±  1%       ~ (p=0.984 n=20)
UnionGenericDecode-4                       1.177µ ±  1%    1.194µ ±  3%       ~ (p=0.351 n=20)
UnionGenericEncode-4                       557.9n ±  1%    559.2n ±  1%       ~ (p=0.753 n=20)
UnionMapStructDecode-4                     939.5n ±  1%    944.8n ±  1%       ~ (p=0.799 n=20)
UnionResolvedStructDecode/registered-4     243.5n ±  2%    244.6n ±  3%       ~ (p=0.525 n=20)
UnionResolvedStructDecode/unregistered-4   889.5n ±  1%    891.1n ±  3%       ~ (p=0.862 n=20)
CodecBuildDisableCaching-4                 3.698µ ±  3%    3.709µ ±  2%       ~ (p=1.000 n=20)
SchemaParse-4                              43.95µ ±  1%    43.75µ ±  1%       ~ (p=0.414 n=20)
geomean                                    1.203µ          1.206µ        +0.25%

                                │    base.txt    │               head.txt                │
                                │      B/s       │      B/s        vs base               │
ArrayEncode_Int32_1B/n=10-4        127.9Mi ±  2%    126.2Mi ±  2%       ~ (p=0.234 n=20)
ArrayEncode_Int32_1B/n=100-4       560.5Mi ±  1%    550.5Mi ±  1%       ~ (p=0.059 n=20)
ArrayEncode_Int32_1B/n=1000-4      924.7Mi ±  1%    920.7Mi ±  1%       ~ (p=0.602 n=20)
ArrayEncode_Int32_2B/n=10-4        222.4Mi ±  1%    218.9Mi ±  2%       ~ (p=0.028 n=20)
ArrayEncode_Int32_2B/n=100-4       916.6Mi ±  2%    921.6Mi ±  2%       ~ (p=0.968 n=20)
ArrayEncode_Int32_2B/n=1000-4      1.282Gi ±  2%    1.271Gi ±  3%       ~ (p=0.429 n=20)
ArrayEncode_Int32_Wide/n=10-4      306.7Mi ±  2%    307.1Mi ±  1%       ~ (p=0.862 n=20)
ArrayEncode_Int32_Wide/n=100-4    1002.1Mi ±  1%    993.9Mi ±  2%       ~ (p=0.134 n=20)
ArrayEncode_Int32_Wide/n=1000-4    1.185Gi ±  2%    1.174Gi ±  1%       ~ (p=0.889 n=20)
ArrayEncode_Int64_1B/n=10-4        130.0Mi ±  1%    131.5Mi ±  2%       ~ (p=0.565 n=20)
ArrayEncode_Int64_1B/n=100-4       556.9Mi ±  1%    551.2Mi ±  1%       ~ (p=0.015 n=20)
ArrayEncode_Int64_1B/n=1000-4      917.3Mi ±  1%    902.0Mi ±  2%       ~ (p=0.081 n=20)
ArrayEncode_Int64_2B/n=10-4        221.6Mi ±  3%    218.9Mi ±  2%       ~ (p=0.038 n=20)
ArrayEncode_Int64_2B/n=100-4       914.7Mi ±  1%    904.5Mi ±  1%       ~ (p=0.114 n=20)
ArrayEncode_Int64_2B/n=1000-4      1.278Gi ±  1%    1.266Gi ±  2%       ~ (p=0.327 n=20)
ArrayEncode_Int64_Wide/n=10-4      507.9Mi ±  2%    503.5Mi ±  2%       ~ (p=0.565 n=20)
ArrayEncode_Int64_Wide/n=100-4     981.5Mi ± 22%   1009.4Mi ± 18%       ~ (p=0.799 n=20)
ArrayEncode_Int64_Wide/n=1000-4    1.171Gi ± 10%    1.184Gi ±  9%       ~ (p=0.698 n=20)
ArrayDecode_Int32_1B/n=10-4        42.72Mi ±  3%    42.55Mi ±  4%       ~ (p=0.678 n=20)
ArrayDecode_Int32_1B/n=100-4       271.4Mi ±  1%    270.6Mi ±  1%       ~ (p=0.512 n=20)
ArrayDecode_Int32_1B/n=1000-4      650.2Mi ±  1%    650.2Mi ±  3%       ~ (p=0.773 n=20)
ArrayDecode_Int32_2B/n=10-4        74.50Mi ±  3%    75.44Mi ±  3%       ~ (p=0.878 n=20)
ArrayDecode_Int32_2B/n=100-4       400.5Mi ±  1%    405.5Mi ±  1%       ~ (p=0.410 n=20)
ArrayDecode_Int32_2B/n=1000-4      652.6Mi ±  1%    654.4Mi ±  1%       ~ (p=0.799 n=20)
ArrayDecode_Int32_Wide/n=10-4      136.4Mi ±  2%    135.3Mi ±  1%       ~ (p=0.414 n=20)
ArrayDecode_Int32_Wide/n=100-4     618.2Mi ±  2%    610.1Mi ±  1%       ~ (p=0.461 n=20)
ArrayDecode_Int32_Wide/n=1000-4    814.0Mi ±  1%    811.2Mi ±  1%       ~ (p=0.429 n=20)
ArrayDecode_Int64_1B/n=10-4        42.62Mi ±  2%    41.32Mi ±  1%  -3.05% (p=0.001 n=20)
ArrayDecode_Int64_1B/n=100-4       269.4Mi ±  2%    269.8Mi ±  2%       ~ (p=0.925 n=20)
ArrayDecode_Int64_1B/n=1000-4      661.2Mi ±  1%    662.7Mi ±  2%       ~ (p=0.904 n=20)
ArrayDecode_Int64_2B/n=10-4        72.68Mi ±  3%    73.09Mi ±  3%       ~ (p=0.995 n=20)
ArrayDecode_Int64_2B/n=100-4       395.6Mi ±  1%    394.6Mi ±  2%       ~ (p=0.380 n=20)
ArrayDecode_Int64_2B/n=1000-4      632.2Mi ±  2%    640.9Mi ±  1%       ~ (p=0.192 n=20)
ArrayDecode_Int64_Wide/n=10-4      240.1Mi ±  2%    237.8Mi ±  3%       ~ (p=0.620 n=20)
ArrayDecode_Int64_Wide/n=100-4     788.6Mi ±  2%    779.6Mi ±  1%       ~ (p=0.091 n=20)
ArrayDecode_Int64_Wide/n=1000-4    960.2Mi ±  1%    947.9Mi ±  1%       ~ (p=0.030 n=20)
ArrayDecode_Float32/n=10-4         151.9Mi ±  3%    152.1Mi ±  2%       ~ (p=0.718 n=20)
ArrayDecode_Float32/n=100-4        1.058Gi ±  2%    1.057Gi ±  4%       ~ (p=0.862 n=20)
ArrayDecode_Float32/n=1000-4       2.537Gi ±  3%    2.535Gi ±  6%       ~ (p=0.547 n=20)
ArrayDecode_Float64/n=10-4         283.4Mi ±  3%    286.5Mi ±  2%       ~ (p=0.253 n=20)
ArrayDecode_Float64/n=100-4        1.885Gi ±  2%    1.874Gi ±  3%       ~ (p=0.846 n=20)
ArrayDecode_Float64/n=1000-4       3.882Gi ±  1%    3.915Gi ±  2%       ~ (p=0.414 n=20)
ArrayDecode_Bool/n=10-4            42.37Mi ±  2%    42.51Mi ±  5%       ~ (p=0.794 n=20)
ArrayDecode_Bool/n=100-4           231.3Mi ±  3%    229.4Mi ±  5%       ~ (p=0.968 n=20)
ArrayDecode_Bool/n=1000-4          452.5Mi ±  2%    452.6Mi ±  2%       ~ (p=0.904 n=20)
ArrayDecode_String/n=10-4          129.6Mi ±  3%    127.8Mi ±  4%       ~ (p=0.758 n=20)
ArrayDecode_String/n=100-4         652.7Mi ±  1%    655.5Mi ±  1%       ~ (p=0.820 n=20)
ArrayDecode_String/n=1000-4        914.0Mi ±  1%    905.2Mi ±  2%       ~ (p=0.121 n=20)
NullableUnionPtrDecode-4           32.59Mi ±  3%    32.43Mi ±  3%       ~ (p=0.640 n=20)
NullableUnionSliceDecode-4         102.6Mi ±  1%    103.1Mi ±  3%       ~ (p=0.779 n=20)
SkipUnionRecordDecode-4            201.7Mi ±  2%    200.9Mi ±  2%       ~ (p=0.529 n=20)
SkipRecursiveUnionDecode-4         129.8Mi ±  3%    130.6Mi ±  3%       ~ (p=0.602 n=20)
RecursiveArrayDecode-4             67.42Mi ±  2%    66.73Mi ±  3%       ~ (p=0.172 n=20)
ResolvedRecordDecode-4             98.32Mi ±  1%    98.41Mi ±  2%       ~ (p=0.351 n=20)
geomean                            367.3Mi          366.3Mi        -0.29%

                                         │    base.txt     │                head.txt                │
                                         │      B/op       │     B/op       vs base                 │
ArrayEncode_Int32_1B/n=10-4                  40.00 ±  0%       40.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=100-4                 136.0 ±  0%       136.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=1000-4              1.148Ki ±  0%     1.148Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=10-4                  48.00 ±  0%       48.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=100-4                 232.0 ±  0%       232.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=1000-4              2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=1.000 n=20)
ArrayEncode_Int32_Wide/n=10-4                72.00 ±  0%       72.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=100-4               440.0 ±  0%       440.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=1000-4            4.024Ki ±  0%     4.024Ki ±  0%       ~ (p=0.626 n=20)
ArrayEncode_Int64_1B/n=10-4                  40.00 ±  0%       40.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=100-4                 136.0 ±  0%       136.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=1000-4              1.148Ki ±  0%     1.148Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=10-4                  48.00 ±  0%       48.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=100-4                 232.0 ±  0%       232.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=1000-4              2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=1.000 n=20)
ArrayEncode_Int64_Wide/n=10-4                120.0 ±  0%       120.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=100-4               920.0 ±  0%       920.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=1000-4            8.028Ki ±  0%     8.024Ki ±  0%       ~ (p=0.055 n=20)
ArrayDecode_Int32_1B/n=10-4                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=100-4                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=1000-4                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Int32_2B/n=10-4                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=100-4                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=1000-4                809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Int32_Wide/n=10-4                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=100-4               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=1000-4              810.0 ±  0%       810.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Int64_1B/n=10-4                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=100-4                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=1000-4                809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=10-4                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=100-4                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=1000-4                811.0 ±  0%       811.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Int64_Wide/n=10-4                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=100-4               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=1000-4              816.0 ±  0%       816.0 ±  0%       ~ (p=0.575 n=20)
ArrayDecode_Float32/n=10-4                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=100-4                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=1000-4                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Float64/n=10-4                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=100-4                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=1000-4                 810.0 ±  0%       810.0 ±  0%       ~ (p=0.047 n=20)
ArrayDecode_Bool/n=10-4                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=100-4                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=1000-4                    808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=10-4                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=100-4                 1.797Ki ±  0%     1.797Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=1000-4                8.924Ki ±  0%     8.925Ki ±  0%       ~ (p=0.122 n=20)
UnionMapEncode/long-4                        2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=20) ¹
UnionMapEncode/string-4                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=20) ¹
TypeConvertersDecode/hit-4                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
TypeConvertersDecode/miss-4                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
GenericDecodeWithConverter-4                 413.0 ±  0%       413.0 ±  0%       ~ (p=1.000 n=20) ¹
NullableUnionConverterDecode/ptr-4           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=20) ¹
NullableUnionConverterDecode/slice-4         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=20) ¹
EmbeddedValDecode-4                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=20) ¹
EmbeddedPtrDecode-4                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=20) ¹
EmbeddedValEncode-4                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=20) ¹
EmbeddedPtrEncode-4                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/10-4            72.00 ±  0%       72.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/100-4           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/1000-4        4.276Ki ±  0%     4.276Ki ±  0%       ~ (p=0.543 n=20)
EnumEncode/symbols=3/index=0-4               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=3/index=2-4               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=0-4             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=99-4            18.00 ±  0%       18.00 ±  0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/10-4                642.0 ±  0%       642.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/100-4             4.882Ki ±  0%     4.882Ki ±  0%       ~ (p=0.605 n=20)
MapTextUnmarshalerDecode/1000-4            96.80Ki ±  0%     96.80Ki ±  0%       ~ (p=0.793 n=20)
MapTextMarshalerEncode/10-4                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/100-4               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/1000-4              14.07Ki ±  0%     14.07Ki ±  0%       ~ (p=0.539 n=20)
MapTimeKeyEncode/10-4                        440.0 ±  0%       440.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTimeKeyEncode/100-4                     2.463Ki ±  0%     2.463Ki ±  0%       ~ (p=0.744 n=20)
MapTimeKeyEncode/1000-4                    24.44Ki ±  0%     24.44Ki ±  0%       ~ (p=0.644 n=20)
SuperheroDecode-4                            47.00 ±  0%       47.00 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroEncode-4                            112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=20) ¹
PartialSuperheroDecode-4                     9.000 ±  0%       9.000 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroGenericDecode-4                   1.992Ki ±  0%     1.992Ki ±  0%       ~ (p=1.000 n=20) ¹
SuperheroReadNext-4                        1.624Ki ±  0%     1.624Ki ±  0%       ~ (p=1.000 n=20) ¹
SuperheroGenericEncode-4                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroWriteFlush-4                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
MapDecode/n=10-4                           2.717Ki ±  0%     2.717Ki ±  0%       ~ (p=0.182 n=20)
MapDecode/n=50-4                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=1.000 n=20)
MapDecode/n=200-4                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=0.787 n=20)
MapGenericDecode/n=10-4                    7.734Ki ±  0%     7.734Ki ±  0%       ~ (p=0.407 n=20)
MapGenericDecode/n=50-4                    34.14Ki ±  0%     34.14Ki ±  0%       ~ (p=0.104 n=20)
MapGenericDecode/n=200-4                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.867 n=20)
DecodeSlabSize/128-4                       3.127Ki ±  0%     3.127Ki ±  0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/512-4                       2.633Ki ±  0%     2.633Ki ±  0%       ~ (p=1.000 n=20)
DecodeSlabSize/1024-4                      2.565Ki ±  0%     2.565Ki ±  0%       ~ (p=1.000 n=20)
DecodeSlabSize/4096-4                      2.559Ki ±  0%     2.559Ki ±  0%       ~ (p=1.000 n=20)
EncodeWriteBufSize/128-4                     1.000 ±  0%       1.000 ±  0%       ~ (p=0.695 n=20)
EncodeWriteBufSize/512-4                     1.000 ±  0%       1.000 ±  0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/1024-4                    1.000 ±  0%       1.000 ±  0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/4096-4                    0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/128-4                    4.072Ki ±  0%     4.072Ki ±  0%       ~ (p=0.487 n=20)
DecodeReadBufSize/512-4                    3.915Ki ±  0%     3.915Ki ±  0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/1024-4                   4.321Ki ±  0%     4.321Ki ±  0%       ~ (p=1.000 n=20)
DecodeReadBufSize/4096-4                   7.290Ki ±  0%     7.290Ki ±  0%       ~ (p=1.000 n=20)
NullableUnionPtrDecode-4                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
NullableUnionSliceDecode-4                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=20) ¹
SkipUnionRecordDecode-4                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=20) ¹
SkipRecursiveUnionDecode-4                   2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=20) ¹
RecursiveRecordDecode-4                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=20) ¹
RecursiveArrayDecode-4                     11.38Ki ±  0%     11.38Ki ±  0%       ~ (p=1.000 n=20)
ResolvedRecordDecode-4                       3.500 ± 14%       4.000 ± 25%       ~ (p=0.751 n=20)
RecursiveReadNext-4                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.602 n=20)
LargeBlockDecode/long_array-4              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=0.370 n=20)
LargeBlockDecode/record_array-4            2.289Mi ±  0%     2.289Mi ±  0%       ~ (p=0.594 n=20)
LargeBlockDecode/generic_array-4           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.141 n=20)
LargeBlockDecode/map-4                     4.564Mi ±  0%     4.564Mi ±  0%       ~ (p=0.813 n=20)
UnionConverterEncoderBuild/2-4             8.426Ki ±  0%     8.425Ki ±  0%       ~ (p=0.652 n=20)
UnionConverterEncoderBuild/32-4            8.430Ki ±  0%     8.431Ki ±  0%       ~ (p=0.856 n=20)
UnionGenericDecode-4                       1.249Ki ±  0%     1.249Ki ±  0%       ~ (p=1.000 n=20) ¹
UnionGenericEncode-4                         24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=20) ¹
UnionMapStructDecode-4                       911.0 ±  0%       911.0 ±  0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/registered-4       111.0 ±  0%       111.0 ±  0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/unregistered-4     895.0 ±  0%       895.0 ±  0%       ~ (p=1.000 n=20) ¹
CodecBuildDisableCaching-4                 3.767Ki ±  0%     3.767Ki ±  0%       ~ (p=1.000 n=20) ¹
SchemaParse-4                              39.93Ki ±  0%     39.94Ki ±  0%       ~ (p=0.276 n=20)
geomean                                                  ²                  +0.11%                ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                         │   base.txt    │               head.txt               │
                                         │   allocs/op   │  allocs/op   vs base                 │
ArrayEncode_Int32_1B/n=10-4                 2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=100-4                2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=1000-4               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=10-4                 2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=100-4                2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=1000-4               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=10-4               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=100-4              2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=1000-4             2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=10-4                 2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=100-4                2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=1000-4               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=10-4                 2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=100-4                2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=1000-4               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=10-4               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=100-4              2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=1000-4             2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=10-4                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=100-4                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=1000-4               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=10-4                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=100-4                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=1000-4               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=10-4               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=100-4              4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=1000-4             4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=10-4                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=100-4                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=1000-4               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=10-4                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=100-4                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=1000-4               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=10-4               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=100-4              4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=1000-4             4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=10-4                  4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=100-4                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=1000-4                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=10-4                  4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=100-4                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=1000-4                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=10-4                     4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=100-4                    4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=1000-4                   4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=10-4                   5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=100-4                  6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=1000-4                 27.00 ± 0%      27.00 ± 0%       ~ (p=1.000 n=20) ¹
UnionMapEncode/long-4                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
UnionMapEncode/string-4                     1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
TypeConvertersDecode/hit-4                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
TypeConvertersDecode/miss-4                 0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
GenericDecodeWithConverter-4                8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=20) ¹
NullableUnionConverterDecode/ptr-4          3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=20) ¹
NullableUnionConverterDecode/slice-4        2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
EmbeddedValDecode-4                         0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
EmbeddedPtrDecode-4                         0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
EmbeddedValEncode-4                         1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
EmbeddedPtrEncode-4                         1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/10-4           12.00 ± 0%      12.00 ± 0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/100-4          102.0 ± 0%      102.0 ± 0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/1000-4        1.002k ± 0%     1.002k ± 0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=3/index=0-4              2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=3/index=2-4              2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=0-4            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=99-4           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/10-4               36.00 ± 0%      36.00 ± 0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/100-4              306.0 ± 0%      306.0 ± 0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/1000-4            3.019k ± 0%     3.019k ± 0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/10-4                 14.00 ± 0%      14.00 ± 0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/100-4                104.0 ± 0%      104.0 ± 0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/1000-4              1.004k ± 0%     1.004k ± 0%       ~ (p=1.000 n=20) ¹
MapTimeKeyEncode/10-4                       4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
MapTimeKeyEncode/100-4                      4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
MapTimeKeyEncode/1000-4                     4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
SuperheroDecode-4                           0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
SuperheroEncode-4                           1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
PartialSuperheroDecode-4                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
SuperheroGenericDecode-4                    60.00 ± 0%      60.00 ± 0%       ~ (p=1.000 n=20) ¹
SuperheroReadNext-4                         28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=20) ¹
SuperheroGenericEncode-4                    1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
SuperheroWriteFlush-4                       0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
MapDecode/n=10-4                            56.00 ± 0%      56.00 ± 0%       ~ (p=1.000 n=20) ¹
MapDecode/n=50-4                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=20) ¹
MapDecode/n=200-4                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=20) ¹
MapGenericDecode/n=10-4                     176.0 ± 0%      176.0 ± 0%       ~ (p=1.000 n=20) ¹
MapGenericDecode/n=50-4                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=20) ¹
MapGenericDecode/n=200-4                   3.040k ± 0%     3.040k ± 0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/128-4                        25.00 ± 0%      25.00 ± 0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/512-4                        5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/1024-4                       2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/4096-4                       0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/128-4                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/512-4                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/1024-4                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/4096-4                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/128-4                     28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/512-4                     11.00 ± 0%      11.00 ± 0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/1024-4                    8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/4096-4                    7.000 ± 0%      7.000 ± 0%       ~ (p=1.000 n=20) ¹
NullableUnionPtrDecode-4                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
NullableUnionSliceDecode-4                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
SkipUnionRecordDecode-4                     0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
SkipRecursiveUnionDecode-4                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
RecursiveRecordDecode-4                     100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=20) ¹
RecursiveArrayDecode-4                      122.0 ± 0%      122.0 ± 0%       ~ (p=1.000 n=20) ¹
ResolvedRecordDecode-4                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
RecursiveReadNext-4                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=20) ¹
LargeBlockDecode/long_array-4               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
LargeBlockDecode/record_array-4             5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=20)
LargeBlockDecode/generic_array-4           100.0k ± 0%     100.0k ± 0%       ~ (p=0.502 n=20)
LargeBlockDecode/map-4                     100.7k ± 0%     100.7k ± 0%       ~ (p=0.918 n=20)
UnionConverterEncoderBuild/2-4              201.0 ± 0%      201.0 ± 0%       ~ (p=1.000 n=20)
UnionConverterEncoderBuild/32-4             201.0 ± 0%      201.0 ± 0%       ~ (p=1.000 n=20)
UnionGenericDecode-4                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=20) ¹
UnionGenericEncode-4                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
UnionMapStructDecode-4                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/registered-4      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/unregistered-4    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=20) ¹
CodecBuildDisableCaching-4                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=20) ¹
SchemaParse-4                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=20) ¹
geomean                                                ²                +0.00%                ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                  │  base.txt   │              head.txt              │
                                  │   sec/op    │   sec/op     vs base               │
DeflateEncode-4                     88.54µ ± 1%   89.06µ ± 1%       ~ (p=0.968 n=20)
ZstdEncodeDecodeLowEntropyLong-4    6.943µ ± 2%   6.904µ ± 4%       ~ (p=0.947 n=20)
ZstdEncodeDecodeHighEntropyLong-4   8.076µ ± 7%   8.075µ ± 5%       ~ (p=0.862 n=20)
geomean                             17.06µ        17.06µ       +0.01%

                                  │   base.txt   │              head.txt               │
                                  │     B/op     │     B/op      vs base               │
DeflateEncode-4                     12.64Ki ± 3%   12.54Ki ± 2%       ~ (p=0.733 n=20)
ZstdEncodeDecodeLowEntropyLong-4    20.20Ki ± 1%   20.23Ki ± 0%       ~ (p=0.673 n=20)
ZstdEncodeDecodeHighEntropyLong-4   32.49Ki ± 0%   32.49Ki ± 0%       ~ (p=0.878 n=20)
geomean                             20.24Ki        20.20Ki       -0.23%

                                  │  base.txt  │              head.txt               │
                                  │ allocs/op  │ allocs/op   vs base                 │
DeflateEncode-4                     2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=20) ¹
ZstdEncodeDecodeLowEntropyLong-4    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=20) ¹
ZstdEncodeDecodeHighEntropyLong-4   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=20) ¹
geomean                             2.289        2.289       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                   │  base.txt   │              head.txt              │
                   │   sec/op    │   sec/op     vs base               │
Crc64/64KB-4         127.6µ ± 0%   127.4µ ± 0%       ~ (p=0.080 n=20)
Crc64/4KB-4          7.916µ ± 0%   7.920µ ± 0%       ~ (p=0.372 n=20)
Crc64/1KB-4          1.955µ ± 0%   1.956µ ± 0%       ~ (p=0.763 n=20)
Sum/BigEndian-4      7.915µ ± 0%   7.915µ ± 0%       ~ (p=0.303 n=20)
Sum/LittleEndian-4   7.912µ ± 0%   7.911µ ± 0%       ~ (p=0.473 n=20)
geomean              10.43µ        10.43µ       -0.01%

                   │   base.txt   │              head.txt               │
                   │     B/s      │     B/s       vs base               │
Crc64/64KB-4         489.7Mi ± 0%   490.4Mi ± 0%       ~ (p=0.080 n=20)
Crc64/4KB-4          493.5Mi ± 0%   493.3Mi ± 0%       ~ (p=0.344 n=20)
Crc64/1KB-4          499.7Mi ± 0%   499.3Mi ± 0%       ~ (p=0.784 n=20)
Sum/BigEndian-4      493.5Mi ± 0%   493.6Mi ± 0%       ~ (p=0.262 n=20)
Sum/LittleEndian-4   493.7Mi ± 0%   493.8Mi ± 0%       ~ (p=0.465 n=20)
geomean              494.0Mi        494.1Mi       +0.02%

                   │   base.txt   │              head.txt               │
                   │     B/op     │    B/op     vs base                 │
Crc64/64KB-4         0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=20) ¹
Crc64/4KB-4          0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=20) ¹
Crc64/1KB-4          0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=20) ¹
Sum/BigEndian-4      0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=20) ¹
Sum/LittleEndian-4   0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=20) ¹
geomean                         ²               +0.00%                ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                   │   base.txt   │              head.txt               │
                   │  allocs/op   │ allocs/op   vs base                 │
Crc64/64KB-4         0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=20) ¹
Crc64/4KB-4          0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=20) ¹
Crc64/1KB-4          0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=20) ¹
Sum/BigEndian-4      0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=20) ¹
Sum/LittleEndian-4   0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=20) ¹
geomean                         ²               +0.00%                ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/soe
                     │  base.txt   │              head.txt              │
                     │   sec/op    │   sec/op     vs base               │
EncodeSmall-4          61.91n ± 1%   62.17n ± 1%       ~ (p=0.654 n=20)
EncodeRecord-4         77.98n ± 2%   77.61n ± 2%       ~ (p=0.369 n=20)
AppendEncodeSmall-4    51.11n ± 4%   50.56n ± 1%       ~ (p=0.029 n=20)
AppendEncodeRecord-4   64.01n ± 3%   63.70n ± 1%       ~ (p=0.224 n=20)
geomean                63.04n        62.79n       -0.40%

                     │  base.txt  │              head.txt               │
                     │    B/op    │    B/op     vs base                 │
EncodeSmall-4          16.00 ± 0%   16.00 ± 0%       ~ (p=1.000 n=20) ¹
EncodeRecord-4         24.00 ± 0%   24.00 ± 0%       ~ (p=1.000 n=20) ¹
AppendEncodeSmall-4    1.000 ± 0%   1.000 ± 0%       ~ (p=1.000 n=20) ¹
AppendEncodeRecord-4   8.000 ± 0%   8.000 ± 0%       ~ (p=1.000 n=20) ¹
geomean                7.445        7.445       +0.00%
¹ all samples are equal

                     │  base.txt  │              head.txt               │
                     │ allocs/op  │ allocs/op   vs base                 │
EncodeSmall-4          2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=20) ¹
EncodeRecord-4         2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=20) ¹
AppendEncodeSmall-4    1.000 ± 0%   1.000 ± 0%       ~ (p=1.000 n=20) ¹
AppendEncodeRecord-4   1.000 ± 0%   1.000 ± 0%       ~ (p=1.000 n=20) ¹
geomean                1.414        1.414       +0.00%
¹ all samples are equal
```

</details>

> Instruction counts don't depend on the machine's load, but can't show slower use of memory.
> To measure time, run this workflow by hand with **timing** on.
