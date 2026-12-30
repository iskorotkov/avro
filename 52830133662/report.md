## Benchmark report

**No change over 5%**

`ddf0165` (base) vs `d8028bb` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Xeon(R) 6975P-C
                                         │   base.txt   │               head.txt               │
                                         │    sec/op    │    sec/op      vs base               │
ArrayEncode_Int32_1B/n=10-4                102.5n ±  1%    104.5n ±  2%       ~ (p=0.059 n=20)
ArrayEncode_Int32_1B/n=100-4               193.0n ±  1%    196.3n ±  2%  +1.71% (p=0.006 n=20)
ArrayEncode_Int32_1B/n=1000-4              1.135µ ±  1%    1.145µ ±  2%       ~ (p=0.292 n=20)
ArrayEncode_Int32_2B/n=10-4                105.6n ±  2%    107.5n ±  1%       ~ (p=0.025 n=20)
ArrayEncode_Int32_2B/n=100-4               224.3n ±  2%    227.5n ±  1%       ~ (p=0.218 n=20)
ArrayEncode_Int32_2B/n=1000-4              1.537µ ±  2%    1.550µ ±  1%       ~ (p=0.208 n=20)
ArrayEncode_Int32_Wide/n=10-4              141.4n ±  3%    142.1n ±  2%       ~ (p=0.425 n=20)
ArrayEncode_Int32_Wide/n=100-4             408.9n ±  1%    406.9n ±  1%       ~ (p=0.551 n=20)
ArrayEncode_Int32_Wide/n=1000-4            3.408µ ±  1%    3.410µ ±  2%       ~ (p=0.899 n=20)
ArrayEncode_Int64_1B/n=10-4                103.1n ±  2%    102.7n ±  2%       ~ (p=0.542 n=20)
ArrayEncode_Int64_1B/n=100-4               191.3n ±  2%    191.5n ±  1%       ~ (p=0.425 n=20)
ArrayEncode_Int64_1B/n=1000-4              1.151µ ±  1%    1.149µ ±  2%       ~ (p=0.597 n=20)
ArrayEncode_Int64_2B/n=10-4                105.7n ±  2%    107.0n ±  1%       ~ (p=0.060 n=20)
ArrayEncode_Int64_2B/n=100-4               228.4n ±  2%    228.6n ±  1%       ~ (p=0.941 n=20)
ArrayEncode_Int64_2B/n=1000-4              1.554µ ±  2%    1.534µ ±  2%       ~ (p=0.251 n=20)
ArrayEncode_Int64_Wide/n=10-4              167.8n ±  2%    169.6n ±  2%       ~ (p=0.931 n=20)
ArrayEncode_Int64_Wide/n=100-4             805.9n ± 16%    715.9n ± 17%       ~ (p=0.825 n=20)
ArrayEncode_Int64_Wide/n=1000-4            6.862µ ± 12%    6.239µ ± 13%       ~ (p=0.899 n=20)
ArrayDecode_Int32_1B/n=10-4                288.4n ±  2%    291.8n ±  3%       ~ (p=0.045 n=20)
ArrayDecode_Int32_1B/n=100-4               379.1n ±  1%    379.9n ±  1%       ~ (p=0.654 n=20)
ArrayDecode_Int32_1B/n=1000-4              1.632µ ±  2%    1.637µ ±  2%       ~ (p=0.155 n=20)
ArrayDecode_Int32_2B/n=10-4                299.3n ±  1%    300.9n ±  1%       ~ (p=0.516 n=20)
ArrayDecode_Int32_2B/n=100-4               502.9n ±  1%    506.9n ±  1%       ~ (p=0.185 n=20)
ArrayDecode_Int32_2B/n=1000-4              3.191µ ±  1%    3.203µ ±  1%       ~ (p=0.245 n=20)
ArrayDecode_Int32_Wide/n=10-4              306.6n ±  1%    311.9n ±  2%       ~ (p=0.159 n=20)
ArrayDecode_Int32_Wide/n=100-4             665.2n ±  1%    662.9n ±  2%       ~ (p=0.499 n=20)
ArrayDecode_Int32_Wide/n=1000-4            5.081µ ±  2%    5.075µ ±  1%       ~ (p=0.857 n=20)
ArrayDecode_Int64_1B/n=10-4                292.8n ±  2%    286.0n ±  2%       ~ (p=0.052 n=20)
ArrayDecode_Int64_1B/n=100-4               379.9n ±  2%    379.4n ±  2%       ~ (p=0.947 n=20)
ArrayDecode_Int64_1B/n=1000-4              1.621µ ±  2%    1.604µ ±  1%       ~ (p=0.092 n=20)
ArrayDecode_Int64_2B/n=10-4                307.6n ±  2%    305.5n ±  2%       ~ (p=0.482 n=20)
ArrayDecode_Int64_2B/n=100-4               515.7n ±  2%    513.1n ±  2%       ~ (p=0.372 n=20)
ArrayDecode_Int64_2B/n=1000-4              3.285µ ±  1%    3.285µ ±  1%       ~ (p=0.499 n=20)
ArrayDecode_Int64_Wide/n=10-4              340.4n ±  3%    339.9n ±  2%       ~ (p=0.805 n=20)
ArrayDecode_Int64_Wide/n=100-4             1.060µ ±  1%    1.048µ ±  1%       ~ (p=0.022 n=20)
ArrayDecode_Int64_Wide/n=1000-4            8.657µ ±  1%    8.637µ ±  1%       ~ (p=0.763 n=20)
ArrayDecode_Float32/n=10-4                 275.2n ±  2%    273.0n ±  1%       ~ (p=0.098 n=20)
ArrayDecode_Float32/n=100-4                367.5n ±  1%    371.8n ±  1%       ~ (p=0.256 n=20)
ArrayDecode_Float32/n=1000-4               1.572µ ±  3%    1.573µ ±  3%       ~ (p=0.507 n=20)
ArrayDecode_Float64/n=10-4                 280.0n ±  3%    280.6n ±  1%       ~ (p=0.899 n=20)
ArrayDecode_Float64/n=100-4                412.1n ±  1%    408.5n ±  2%       ~ (p=0.482 n=20)
ArrayDecode_Float64/n=1000-4               2.068µ ±  2%    2.063µ ±  3%       ~ (p=0.482 n=20)
ArrayDecode_Bool/n=10-4                    298.1n ±  2%    294.7n ±  3%       ~ (p=0.304 n=20)
ArrayDecode_Bool/n=100-4                   445.9n ±  1%    444.9n ±  2%       ~ (p=0.794 n=20)
ArrayDecode_Bool/n=1000-4                  2.353µ ±  1%    2.343µ ±  2%       ~ (p=0.952 n=20)
ArrayDecode_String/n=10-4                  538.6n ±  2%    539.5n ±  2%       ~ (p=0.862 n=20)
ArrayDecode_String/n=100-4                 1.215µ ±  1%    1.215µ ±  1%       ~ (p=0.963 n=20)
ArrayDecode_String/n=1000-4                9.780µ ±  1%    9.970µ ±  2%       ~ (p=0.091 n=20)
UnionMapEncode/long-4                      180.0n ±  1%    180.1n ±  1%       ~ (p=0.542 n=20)
UnionMapEncode/string-4                    181.5n ±  1%    182.9n ±  2%       ~ (p=0.547 n=20)
TypeConvertersDecode/hit-4                 28.93n ±  3%    29.48n ±  2%       ~ (p=0.268 n=20)
TypeConvertersDecode/miss-4                22.19n ±  4%    22.34n ±  4%       ~ (p=0.713 n=20)
GenericDecodeWithConverter-4               410.3n ±  1%    414.1n ±  1%       ~ (p=0.473 n=20)
NullableUnionConverterDecode/ptr-4         183.6n ±  1%    182.9n ±  1%       ~ (p=0.569 n=20)
NullableUnionConverterDecode/slice-4       174.2n ±  1%    173.6n ±  1%       ~ (p=0.763 n=20)
EmbeddedValDecode-4                        76.10n ±  3%    76.33n ±  2%       ~ (p=0.565 n=20)
EmbeddedPtrDecode-4                        76.22n ±  3%    75.77n ±  2%       ~ (p=0.457 n=20)
EmbeddedValEncode-4                        76.80n ±  3%    77.59n ±  3%       ~ (p=0.659 n=20)
EmbeddedPtrEncode-4                        79.54n ±  1%    79.43n ±  3%       ~ (p=1.000 n=20)
EnumArrayTextMarshalerEncode/10-4          327.9n ±  1%    325.5n ±  2%       ~ (p=0.208 n=20)
EnumArrayTextMarshalerEncode/100-4         2.582µ ±  1%    2.559µ ±  1%       ~ (p=0.055 n=20)
EnumArrayTextMarshalerEncode/1000-4        25.28µ ±  2%    24.91µ ±  2%       ~ (p=0.256 n=20)
EnumEncode/symbols=3/index=0-4             70.99n ±  2%    70.92n ±  2%       ~ (p=0.820 n=20)
EnumEncode/symbols=3/index=2-4             73.55n ±  2%    73.89n ±  2%       ~ (p=0.418 n=20)
EnumEncode/symbols=100/index=0-4           67.86n ±  1%    68.20n ±  3%       ~ (p=0.425 n=20)
EnumEncode/symbols=100/index=99-4          277.4n ±  2%    278.9n ±  1%       ~ (p=0.441 n=20)
MapTextUnmarshalerDecode/10-4              1.357µ ±  2%    1.357µ ±  2%       ~ (p=0.433 n=20)
MapTextUnmarshalerDecode/100-4             11.78µ ±  2%    11.78µ ±  2%       ~ (p=0.899 n=20)
MapTextUnmarshalerDecode/1000-4            147.0µ ±  2%    146.6µ ±  1%       ~ (p=0.862 n=20)
MapTextMarshalerEncode/10-4                702.9n ±  1%    708.5n ±  2%       ~ (p=0.351 n=20)
MapTextMarshalerEncode/100-4               4.618µ ±  3%    4.658µ ±  2%       ~ (p=0.877 n=20)
MapTextMarshalerEncode/1000-4              49.00µ ±  1%    48.68µ ±  1%       ~ (p=0.341 n=20)
MapTimeKeyEncode/10-4                      797.5n ±  2%    807.2n ±  2%       ~ (p=0.024 n=20)
MapTimeKeyEncode/100-4                     5.591µ ±  2%    5.576µ ±  3%       ~ (p=0.963 n=20)
MapTimeKeyEncode/1000-4                    53.59µ ±  2%    54.16µ ±  2%       ~ (p=0.256 n=20)
SuperheroDecode-4                          221.8n ±  6%    218.4n ±  2%       ~ (p=0.490 n=20)
SuperheroEncode-4                          198.7n ±  2%    200.5n ±  4%       ~ (p=0.616 n=20)
PartialSuperheroDecode-4                   93.14n ±  3%    91.73n ±  4%       ~ (p=0.583 n=20)
SuperheroGenericDecode-4                   2.863µ ±  1%    2.881µ ±  1%       ~ (p=0.208 n=20)
SuperheroReadNext-4                        1.203µ ±  1%    1.218µ ±  1%       ~ (p=0.109 n=20)
SuperheroGenericEncode-4                   1.687µ ±  3%    1.677µ ±  1%       ~ (p=0.644 n=20)
SuperheroWriteFlush-4                      144.6n ±  2%    143.8n ±  2%       ~ (p=0.784 n=20)
MapDecode/n=10-4                           2.967µ ±  1%    2.968µ ±  1%       ~ (p=0.857 n=20)
MapDecode/n=50-4                           11.95µ ±  1%    11.97µ ±  1%       ~ (p=0.525 n=20)
MapDecode/n=200-4                          55.11µ ±  2%    55.51µ ±  1%       ~ (p=0.301 n=20)
MapGenericDecode/n=10-4                    9.045µ ±  2%    9.137µ ±  2%       ~ (p=0.245 n=20)
MapGenericDecode/n=50-4                    39.82µ ±  1%    39.96µ ±  2%       ~ (p=0.620 n=20)
MapGenericDecode/n=200-4                   166.2µ ±  2%    167.3µ ±  2%       ~ (p=0.678 n=20)
DecodeSlabSize/128-4                       3.693µ ±  2%    3.676µ ±  2%       ~ (p=0.962 n=20)
DecodeSlabSize/512-4                       3.438µ ±  4%    3.447µ ±  3%       ~ (p=0.909 n=20)
DecodeSlabSize/1024-4                      3.278µ ±  2%    3.297µ ±  1%       ~ (p=0.516 n=20)
DecodeSlabSize/4096-4                      3.363µ ±  2%    3.304µ ±  2%       ~ (p=0.253 n=20)
EncodeWriteBufSize/128-4                   2.401µ ±  4%    2.367µ ±  4%       ~ (p=0.185 n=20)
EncodeWriteBufSize/512-4                   2.369µ ±  4%    2.352µ ±  5%       ~ (p=0.425 n=20)
EncodeWriteBufSize/1024-4                  2.367µ ±  5%    2.353µ ±  3%       ~ (p=0.331 n=20)
EncodeWriteBufSize/4096-4                  2.380µ ±  3%    2.367µ ±  3%       ~ (p=0.878 n=20)
DecodeReadBufSize/128-4                    4.820µ ±  2%    4.811µ ±  2%       ~ (p=0.952 n=20)
DecodeReadBufSize/512-4                    3.963µ ±  3%    3.914µ ±  1%       ~ (p=0.457 n=20)
DecodeReadBufSize/1024-4                   3.870µ ±  2%    3.823µ ±  1%       ~ (p=0.144 n=20)
DecodeReadBufSize/4096-4                   4.346µ ±  1%    4.308µ ±  2%       ~ (p=0.144 n=20)
NullableUnionPtrDecode-4                   62.96n ±  3%    63.09n ±  3%       ~ (p=0.835 n=20)
NullableUnionSliceDecode-4                 70.50n ±  4%    70.17n ±  1%       ~ (p=0.995 n=20)
SkipUnionRecordDecode-4                    87.05n ±  2%    86.83n ±  2%       ~ (p=0.640 n=20)
SkipRecursiveUnionDecode-4                 268.0n ±  3%    266.2n ±  3%       ~ (p=0.825 n=20)
RecursiveRecordDecode-4                    4.207µ ±  2%    4.228µ ±  2%       ~ (p=0.140 n=20)
RecursiveArrayDecode-4                     14.84µ ±  1%    14.99µ ±  2%       ~ (p=0.129 n=20)
ResolvedRecordDecode-4                     113.4n ±  1%    114.8n ±  1%       ~ (p=0.047 n=20)
RecursiveReadNext-4                        348.9µ ±  5%    345.5µ ±  6%       ~ (p=0.678 n=20)
LargeBlockDecode/long_array-4              245.4µ ±  3%    243.7µ ±  4%       ~ (p=0.841 n=20)
LargeBlockDecode/record_array-4            1.667m ±  4%    1.697m ±  8%       ~ (p=0.221 n=20)
LargeBlockDecode/generic_array-4           4.665m ±  2%    4.822m ±  4%       ~ (p=0.038 n=20)
LargeBlockDecode/map-4                     9.875m ±  2%    9.839m ±  2%       ~ (p=0.583 n=20)
UnionConverterEncoderBuild/2-4             9.821µ ±  1%    9.912µ ±  2%       ~ (p=0.221 n=20)
UnionConverterEncoderBuild/32-4            9.864µ ±  2%    9.911µ ±  2%       ~ (p=0.607 n=20)
UnionGenericDecode-4                       1.248µ ±  1%    1.264µ ±  2%       ~ (p=0.095 n=20)
UnionGenericEncode-4                       594.1n ±  2%    599.5n ±  1%       ~ (p=0.185 n=20)
UnionMapStructDecode-4                     994.6n ±  2%   1019.0n ±  2%       ~ (p=0.021 n=20)
UnionResolvedStructDecode/registered-4     263.1n ±  1%    264.8n ±  1%       ~ (p=0.208 n=20)
UnionResolvedStructDecode/unregistered-4   937.4n ±  2%    947.3n ±  1%       ~ (p=0.418 n=20)
CodecBuildDisableCaching-4                 3.919µ ±  3%    3.924µ ±  3%       ~ (p=0.654 n=20)
SchemaParse-4                              46.38µ ±  2%    46.58µ ±  1%       ~ (p=0.461 n=20)
geomean                                    1.271µ          1.271µ        -0.02%

                                │   base.txt    │               head.txt                │
                                │      B/s      │      B/s        vs base               │
ArrayEncode_Int32_1B/n=10-4       120.9Mi ±  1%    118.6Mi ±  2%       ~ (p=0.063 n=20)
ArrayEncode_Int32_1B/n=100-4      518.8Mi ±  1%    510.1Mi ±  2%  -1.69% (p=0.006 n=20)
ArrayEncode_Int32_1B/n=1000-4     875.2Mi ±  1%    866.7Mi ±  2%       ~ (p=0.327 n=20)
ArrayEncode_Int32_2B/n=10-4       207.7Mi ±  1%    204.0Mi ±  1%       ~ (p=0.025 n=20)
ArrayEncode_Int32_2B/n=100-4      871.3Mi ±  2%    859.3Mi ±  1%       ~ (p=0.211 n=20)
ArrayEncode_Int32_2B/n=1000-4     1.237Gi ±  2%    1.226Gi ±  1%       ~ (p=0.204 n=20)
ArrayEncode_Int32_Wide/n=10-4     290.1Mi ±  3%    288.7Mi ±  2%       ~ (p=0.429 n=20)
ArrayEncode_Int32_Wide/n=100-4    944.6Mi ±  1%    949.1Mi ±  1%       ~ (p=0.551 n=20)
ArrayEncode_Int32_Wide/n=1000-4   1.104Gi ±  1%    1.104Gi ±  2%       ~ (p=0.925 n=20)
ArrayEncode_Int64_1B/n=10-4       120.3Mi ±  2%    120.7Mi ±  2%       ~ (p=0.565 n=20)
ArrayEncode_Int64_1B/n=100-4      523.3Mi ±  2%    522.8Mi ±  1%       ~ (p=0.429 n=20)
ArrayEncode_Int64_1B/n=1000-4     863.0Mi ±  1%    864.0Mi ±  2%       ~ (p=0.602 n=20)
ArrayEncode_Int64_2B/n=10-4       207.6Mi ±  2%    204.9Mi ±  1%       ~ (p=0.060 n=20)
ArrayEncode_Int64_2B/n=100-4      855.9Mi ±  2%    855.0Mi ±  1%       ~ (p=0.925 n=20)
ArrayEncode_Int64_2B/n=1000-4     1.223Gi ±  2%    1.239Gi ±  2%       ~ (p=0.253 n=20)
ArrayEncode_Int64_Wide/n=10-4     477.3Mi ±  2%    472.4Mi ±  2%       ~ (p=0.925 n=20)
ArrayEncode_Int64_Wide/n=100-4    952.9Mi ± 20%   1072.4Mi ± 15%       ~ (p=0.820 n=20)
ArrayEncode_Int64_Wide/n=1000-4   1.092Gi ± 13%    1.200Gi ± 11%       ~ (p=0.899 n=20)
ArrayDecode_Int32_1B/n=10-4       42.99Mi ±  2%    42.48Mi ±  3%       ~ (p=0.045 n=20)
ArrayDecode_Int32_1B/n=100-4      264.2Mi ±  1%    263.6Mi ±  1%       ~ (p=0.659 n=20)
ArrayDecode_Int32_1B/n=1000-4     608.3Mi ±  2%    606.8Mi ±  2%       ~ (p=0.157 n=20)
ArrayDecode_Int32_2B/n=10-4       73.28Mi ±  1%    72.90Mi ±  1%       ~ (p=0.525 n=20)
ArrayDecode_Int32_2B/n=100-4      388.7Mi ±  1%    385.7Mi ±  1%       ~ (p=0.183 n=20)
ArrayDecode_Int32_2B/n=1000-4     610.1Mi ±  1%    607.8Mi ±  1%       ~ (p=0.253 n=20)
ArrayDecode_Int32_Wide/n=10-4     133.8Mi ±  1%    131.5Mi ±  2%       ~ (p=0.167 n=20)
ArrayDecode_Int32_Wide/n=100-4    580.7Mi ±  1%    582.6Mi ±  2%       ~ (p=0.495 n=20)
ArrayDecode_Int32_Wide/n=1000-4   758.5Mi ±  2%    759.3Mi ±  1%       ~ (p=0.856 n=20)
ArrayDecode_Int64_1B/n=10-4       42.35Mi ±  2%    43.34Mi ±  2%       ~ (p=0.052 n=20)
ArrayDecode_Int64_1B/n=100-4      263.6Mi ±  2%    263.9Mi ±  2%       ~ (p=0.947 n=20)
ArrayDecode_Int64_1B/n=1000-4     612.4Mi ±  2%    619.1Mi ±  1%       ~ (p=0.091 n=20)
ArrayDecode_Int64_2B/n=10-4       71.33Mi ±  2%    71.78Mi ±  2%       ~ (p=0.482 n=20)
ArrayDecode_Int64_2B/n=100-4      379.1Mi ±  1%    381.0Mi ±  2%       ~ (p=0.383 n=20)
ArrayDecode_Int64_2B/n=1000-4     592.6Mi ±  1%    592.5Mi ±  1%       ~ (p=0.499 n=20)
ArrayDecode_Int64_Wide/n=10-4     235.3Mi ±  3%    235.6Mi ±  2%       ~ (p=0.815 n=20)
ArrayDecode_Int64_Wide/n=100-4    723.9Mi ±  1%    732.4Mi ±  1%       ~ (p=0.023 n=20)
ArrayDecode_Int64_Wide/n=1000-4   885.8Mi ±  1%    888.0Mi ±  1%       ~ (p=0.779 n=20)
ArrayDecode_Float32/n=10-4        149.0Mi ±  2%    150.2Mi ±  2%       ~ (p=0.095 n=20)
ArrayDecode_Float32/n=100-4       1.026Gi ±  1%    1.014Gi ±  1%       ~ (p=0.253 n=20)
ArrayDecode_Float32/n=1000-4      2.395Gi ±  3%    2.393Gi ±  3%       ~ (p=0.512 n=20)
ArrayDecode_Float64/n=10-4        286.1Mi ±  3%    285.5Mi ±  1%       ~ (p=0.904 n=20)
ArrayDecode_Float64/n=100-4       1.819Gi ±  1%    1.835Gi ±  2%       ~ (p=0.495 n=20)
ArrayDecode_Float64/n=1000-4      3.621Gi ±  2%    3.630Gi ±  3%       ~ (p=0.478 n=20)
ArrayDecode_Bool/n=10-4           41.60Mi ±  2%    42.07Mi ±  2%       ~ (p=0.304 n=20)
ArrayDecode_Bool/n=100-4          224.6Mi ±  1%    225.1Mi ±  2%       ~ (p=0.805 n=20)
ArrayDecode_Bool/n=1000-4         422.0Mi ±  1%    423.7Mi ±  2%       ~ (p=0.968 n=20)
ArrayDecode_String/n=10-4         131.0Mi ±  2%    130.8Mi ±  2%       ~ (p=0.862 n=20)
ArrayDecode_String/n=100-4        624.0Mi ±  1%    624.0Mi ±  1%       ~ (p=0.947 n=20)
ArrayDecode_String/n=1000-4       871.0Mi ±  1%    854.3Mi ±  2%       ~ (p=0.091 n=20)
NullableUnionPtrDecode-4          30.29Mi ±  3%    30.23Mi ±  3%       ~ (p=0.862 n=20)
NullableUnionSliceDecode-4        94.69Mi ±  4%    95.14Mi ±  1%       ~ (p=1.000 n=20)
SkipUnionRecordDecode-4           186.2Mi ±  2%    186.7Mi ±  2%       ~ (p=0.645 n=20)
SkipRecursiveUnionDecode-4        121.0Mi ±  3%    121.8Mi ±  3%       ~ (p=0.825 n=20)
RecursiveArrayDecode-4            63.19Mi ±  1%    62.53Mi ±  2%       ~ (p=0.133 n=20)
ResolvedRecordDecode-4            92.44Mi ±  1%    91.41Mi ±  1%       ~ (p=0.045 n=20)
geomean                           349.6Mi          350.4Mi        +0.23%

                                         │     base.txt     │                head.txt                │
                                         │       B/op       │     B/op       vs base                 │
ArrayEncode_Int32_1B/n=10-4                  40.00 ±   0%       40.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=100-4                 136.0 ±   0%       136.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=1000-4              1.148Ki ±   0%     1.148Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=10-4                  48.00 ±   0%       48.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=100-4                 232.0 ±   0%       232.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=1000-4              2.023Ki ±   0%     2.023Ki ±  0%       ~ (p=0.661 n=20)
ArrayEncode_Int32_Wide/n=10-4                72.00 ±   0%       72.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=100-4               440.0 ±   0%       440.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=1000-4            4.023Ki ±   0%     4.023Ki ±  0%       ~ (p=0.702 n=20)
ArrayEncode_Int64_1B/n=10-4                  40.00 ±   0%       40.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=100-4                 136.0 ±   0%       136.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=1000-4              1.148Ki ±   0%     1.148Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=10-4                  48.00 ±   0%       48.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=100-4                 232.0 ±   0%       232.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=1000-4              2.023Ki ±   0%     2.023Ki ±  0%       ~ (p=0.091 n=20)
ArrayEncode_Int64_Wide/n=10-4                120.0 ±   0%       120.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=100-4               920.0 ±   0%       920.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=1000-4            8.024Ki ±   0%     8.028Ki ±  0%       ~ (p=0.096 n=20)
ArrayDecode_Int32_1B/n=10-4                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=100-4                 808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=1000-4                808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=10-4                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=100-4                 808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=1000-4                809.0 ±   0%       809.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=10-4                808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=100-4               808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=1000-4              810.0 ±   0%       810.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Int64_1B/n=10-4                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=100-4                 808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=1000-4                809.0 ±   0%       809.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=10-4                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=100-4                 808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=1000-4                811.0 ±   0%       811.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Int64_Wide/n=10-4                808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=100-4               808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=1000-4              817.0 ±   0%       817.0 ±  0%       ~ (p=0.480 n=20)
ArrayDecode_Float32/n=10-4                   808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=100-4                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=1000-4                 808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Float64/n=10-4                   808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=100-4                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=1000-4                 810.0 ±   0%       810.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Bool/n=10-4                      808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=100-4                     808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=1000-4                    808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=10-4                  1.789Ki ±   0%     1.789Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=100-4                 1.797Ki ±   0%     1.797Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=1000-4                8.926Ki ±   0%     8.926Ki ±  0%       ~ (p=0.590 n=20)
UnionMapEncode/long-4                        2.000 ±   0%       2.000 ±  0%       ~ (p=1.000 n=20) ¹
UnionMapEncode/string-4                      8.000 ±   0%       8.000 ±  0%       ~ (p=1.000 n=20) ¹
TypeConvertersDecode/hit-4                   0.000 ±   0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
TypeConvertersDecode/miss-4                  0.000 ±   0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
GenericDecodeWithConverter-4                 413.0 ±   0%       413.0 ±  0%       ~ (p=1.000 n=20) ¹
NullableUnionConverterDecode/ptr-4           24.00 ±   0%       24.00 ±  0%       ~ (p=1.000 n=20) ¹
NullableUnionConverterDecode/slice-4         53.00 ±   0%       53.00 ±  0%       ~ (p=1.000 n=20) ¹
EmbeddedValDecode-4                          6.000 ±   0%       6.000 ±  0%       ~ (p=1.000 n=20) ¹
EmbeddedPtrDecode-4                          6.000 ±   0%       6.000 ±  0%       ~ (p=1.000 n=20) ¹
EmbeddedValEncode-4                          16.00 ±   0%       16.00 ±  0%       ~ (p=1.000 n=20) ¹
EmbeddedPtrEncode-4                          16.00 ±   0%       16.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/10-4            72.00 ±   0%       72.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/100-4           456.0 ±   0%       456.0 ±  0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/1000-4        4.277Ki ±   0%     4.277Ki ±  0%       ~ (p=0.748 n=20)
EnumEncode/symbols=3/index=0-4               17.00 ±   0%       17.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=3/index=2-4               17.00 ±   0%       17.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=0-4             17.00 ±   0%       17.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=99-4            18.00 ±   0%       18.00 ±  0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/10-4                642.0 ±   0%       642.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/100-4             4.882Ki ±   0%     4.882Ki ±  0%       ~ (p=0.731 n=20)
MapTextUnmarshalerDecode/1000-4            96.81Ki ±   0%     96.81Ki ±  0%       ~ (p=0.274 n=20)
MapTextMarshalerEncode/10-4                  344.0 ±   0%       344.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/100-4               1.430Ki ±   0%     1.430Ki ±  0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/1000-4              14.07Ki ±   0%     14.07Ki ±  0%       ~ (p=0.122 n=20)
MapTimeKeyEncode/10-4                        440.0 ±   0%       440.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTimeKeyEncode/100-4                     2.463Ki ±   0%     2.463Ki ±  0%       ~ (p=1.000 n=20)
MapTimeKeyEncode/1000-4                    24.45Ki ±   0%     24.45Ki ±  0%       ~ (p=0.634 n=20)
SuperheroDecode-4                            47.00 ±   0%       47.00 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroEncode-4                            112.0 ±   0%       112.0 ±  0%       ~ (p=1.000 n=20) ¹
PartialSuperheroDecode-4                     9.000 ±   0%       9.000 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroGenericDecode-4                   1.992Ki ±   0%     1.992Ki ±  0%       ~ (p=1.000 n=20) ¹
SuperheroReadNext-4                        1.624Ki ±   0%     1.624Ki ±  0%       ~ (p=1.000 n=20) ¹
SuperheroGenericEncode-4                     112.0 ±   0%       112.0 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroWriteFlush-4                        0.000 ±   0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
MapDecode/n=10-4                           2.717Ki ±   0%     2.717Ki ±  0%       ~ (p=1.000 n=20)
MapDecode/n=50-4                           11.24Ki ±   0%     11.24Ki ±  0%       ~ (p=1.000 n=20)
MapDecode/n=200-4                          54.63Ki ±   0%     54.63Ki ±  0%       ~ (p=0.591 n=20)
MapGenericDecode/n=10-4                    7.734Ki ±   0%     7.734Ki ±  0%       ~ (p=0.626 n=20)
MapGenericDecode/n=50-4                    34.14Ki ±   0%     34.14Ki ±  0%       ~ (p=0.415 n=20)
MapGenericDecode/n=200-4                   149.5Ki ±   0%     149.5Ki ±  0%       ~ (p=0.802 n=20)
DecodeSlabSize/128-4                       3.127Ki ±   0%     3.127Ki ±  0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/512-4                       2.633Ki ±   0%     2.633Ki ±  0%       ~ (p=1.000 n=20)
DecodeSlabSize/1024-4                      2.565Ki ±   0%     2.565Ki ±  0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/4096-4                      2.559Ki ±   0%     2.559Ki ±  0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/128-4                     1.000 ± 100%       1.000 ±  0%   0.00% (p=0.008 n=20)
EncodeWriteBufSize/512-4                     1.000 ±   0%       1.000 ±  0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/1024-4                    1.000 ±   0%       1.000 ±  0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/4096-4                    0.000 ±   0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/128-4                    4.072Ki ±   0%     4.072Ki ±  0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/512-4                    3.915Ki ±   0%     3.915Ki ±  0%       ~ (p=1.000 n=20)
DecodeReadBufSize/1024-4                   4.321Ki ±   0%     4.321Ki ±  0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/4096-4                   7.290Ki ±   0%     7.290Ki ±  0%       ~ (p=1.000 n=20)
NullableUnionPtrDecode-4                     0.000 ±   0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
NullableUnionSliceDecode-4                   5.000 ±   0%       5.000 ±  0%       ~ (p=1.000 n=20) ¹
SkipUnionRecordDecode-4                      2.000 ±   0%       2.000 ±  0%       ~ (p=1.000 n=20) ¹
SkipRecursiveUnionDecode-4                   2.000 ±   0%       2.000 ±  0%       ~ (p=1.000 n=20) ¹
RecursiveRecordDecode-4                    1.562Ki ±   0%     1.562Ki ±  0%       ~ (p=1.000 n=20) ¹
RecursiveArrayDecode-4                     11.38Ki ±   0%     11.38Ki ±  0%       ~ (p=1.000 n=20)
ResolvedRecordDecode-4                       3.000 ±  33%       4.000 ± 25%       ~ (p=0.205 n=20)
RecursiveReadNext-4                        721.6Ki ±   0%     721.6Ki ±  0%       ~ (p=0.685 n=20)
LargeBlockDecode/long_array-4              784.1Ki ±   0%     784.1Ki ±  0%       ~ (p=0.888 n=20)
LargeBlockDecode/record_array-4            2.289Mi ±   0%     2.289Mi ±  0%       ~ (p=0.079 n=20)
LargeBlockDecode/generic_array-4           2.295Mi ±   0%     2.295Mi ±  0%       ~ (p=0.185 n=20)
LargeBlockDecode/map-4                     4.564Mi ±   0%     4.564Mi ±  0%       ~ (p=0.243 n=20)
UnionConverterEncoderBuild/2-4             8.427Ki ±   0%     8.426Ki ±  0%       ~ (p=0.773 n=20)
UnionConverterEncoderBuild/32-4            8.431Ki ±   0%     8.432Ki ±  0%       ~ (p=0.804 n=20)
UnionGenericDecode-4                       1.249Ki ±   0%     1.249Ki ±  0%       ~ (p=1.000 n=20) ¹
UnionGenericEncode-4                         24.00 ±   0%       24.00 ±  0%       ~ (p=1.000 n=20) ¹
UnionMapStructDecode-4                       911.0 ±   0%       911.0 ±  0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/registered-4       111.0 ±   0%       111.0 ±  0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/unregistered-4     895.0 ±   0%       895.0 ±  0%       ~ (p=1.000 n=20) ¹
CodecBuildDisableCaching-4                 3.767Ki ±   0%     3.767Ki ±  0%       ~ (p=1.000 n=20) ¹
SchemaParse-4                              39.93Ki ±   0%     39.93Ki ±  0%       ~ (p=0.973 n=20)
geomean                                                   ²                  +0.24%                ²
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
LargeBlockDecode/generic_array-4           100.0k ± 0%     100.0k ± 0%       ~ (p=0.121 n=20)
LargeBlockDecode/map-4                     100.7k ± 0%     100.7k ± 0%       ~ (p=0.955 n=20)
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
DeflateEncode-4                     94.93µ ± 2%   94.64µ ± 2%       ~ (p=0.779 n=20)
ZstdEncodeDecodeLowEntropyLong-4    6.999µ ± 2%   7.073µ ± 2%       ~ (p=0.507 n=20)
ZstdEncodeDecodeHighEntropyLong-4   7.838µ ± 3%   7.954µ ± 2%       ~ (p=0.698 n=20)
geomean                             17.33µ        17.46µ       +0.74%

                                  │   base.txt   │              head.txt               │
                                  │     B/op     │     B/op      vs base               │
DeflateEncode-4                     12.65Ki ± 1%   12.67Ki ± 1%       ~ (p=0.541 n=20)
ZstdEncodeDecodeLowEntropyLong-4    20.23Ki ± 0%   20.25Ki ± 0%       ~ (p=0.551 n=20)
ZstdEncodeDecodeHighEntropyLong-4   32.39Ki ± 1%   32.47Ki ± 0%       ~ (p=0.240 n=20)
geomean                             20.24Ki        20.27Ki       +0.17%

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
Crc64/64KB-4         137.8µ ± 0%   137.8µ ± 0%       ~ (p=0.410 n=20)
Crc64/4KB-4          8.552µ ± 0%   8.546µ ± 0%       ~ (p=0.409 n=20)
Crc64/1KB-4          2.111µ ± 0%   2.111µ ± 0%       ~ (p=0.930 n=20)
Sum/BigEndian-4      8.541µ ± 0%   8.539µ ± 0%       ~ (p=0.713 n=20)
Sum/LittleEndian-4   8.544µ ± 0%   8.539µ ± 0%       ~ (p=0.663 n=20)
geomean              11.27µ        11.26µ       -0.05%

                   │   base.txt   │              head.txt               │
                   │     B/s      │     B/s       vs base               │
Crc64/64KB-4         453.6Mi ± 0%   453.7Mi ± 0%       ~ (p=0.410 n=20)
Crc64/4KB-4          456.8Mi ± 0%   457.1Mi ± 0%       ~ (p=0.410 n=20)
Crc64/1KB-4          462.5Mi ± 0%   462.7Mi ± 0%       ~ (p=0.857 n=20)
Sum/BigEndian-4      457.3Mi ± 0%   457.5Mi ± 0%       ~ (p=0.733 n=20)
Sum/LittleEndian-4   457.2Mi ± 0%   457.5Mi ± 0%       ~ (p=0.597 n=20)
geomean              457.5Mi        457.7Mi       +0.05%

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
EncodeSmall-4          66.85n ± 0%   66.55n ± 1%       ~ (p=0.189 n=20)
EncodeRecord-4         83.37n ± 2%   83.42n ± 2%       ~ (p=0.995 n=20)
AppendEncodeSmall-4    55.20n ± 1%   54.95n ± 1%       ~ (p=0.324 n=20)
AppendEncodeRecord-4   68.70n ± 1%   68.82n ± 1%       ~ (p=0.867 n=20)
geomean                67.81n        67.69n       -0.17%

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
