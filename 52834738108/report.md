## Benchmark report

**No change over 5%**

`c9fb4f2` (base) vs `c9fb4f2` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: AMD EPYC 7763 64-Core Processor                
                                         │  base.txt   │              head.txt               │
                                         │   sec/op    │    sec/op     vs base               │
ArrayEncode_Int32_1B/n=10-4                176.9n ± 4%   176.8n ±  3%       ~ (p=0.654 n=20)
ArrayEncode_Int32_1B/n=100-4               317.7n ± 1%   315.4n ±  2%       ~ (p=0.533 n=20)
ArrayEncode_Int32_1B/n=1000-4              1.906µ ± 1%   1.902µ ±  2%       ~ (p=0.941 n=20)
ArrayEncode_Int32_2B/n=10-4                180.6n ± 3%   180.9n ±  3%       ~ (p=0.753 n=20)
ArrayEncode_Int32_2B/n=100-4               355.7n ± 2%   358.8n ±  3%       ~ (p=0.899 n=20)
ArrayEncode_Int32_2B/n=1000-4              2.351µ ± 2%   2.362µ ±  2%       ~ (p=0.292 n=20)
ArrayEncode_Int32_Wide/n=10-4              221.3n ± 1%   218.2n ±  2%       ~ (p=0.155 n=20)
ArrayEncode_Int32_Wide/n=100-4             750.8n ± 2%   755.0n ±  5%       ~ (p=0.394 n=20)
ArrayEncode_Int32_Wide/n=1000-4            6.442µ ± 2%   6.544µ ±  4%       ~ (p=0.414 n=20)
ArrayEncode_Int64_1B/n=10-4                176.6n ± 3%   175.6n ±  3%       ~ (p=0.899 n=20)
ArrayEncode_Int64_1B/n=100-4               310.3n ± 2%   312.4n ±  2%       ~ (p=0.753 n=20)
ArrayEncode_Int64_1B/n=1000-4              1.918µ ± 2%   1.915µ ±  1%       ~ (p=0.846 n=20)
ArrayEncode_Int64_2B/n=10-4                179.8n ± 3%   178.9n ±  3%       ~ (p=0.635 n=20)
ArrayEncode_Int64_2B/n=100-4               358.4n ± 2%   352.9n ±  3%       ~ (p=0.474 n=20)
ArrayEncode_Int64_2B/n=1000-4              2.372µ ± 1%   2.364µ ±  2%       ~ (p=0.753 n=20)
ArrayEncode_Int64_Wide/n=10-4              282.1n ± 1%   283.1n ±  1%       ~ (p=0.846 n=20)
ArrayEncode_Int64_Wide/n=100-4             1.354µ ± 2%   1.362µ ±  3%       ~ (p=0.245 n=20)
ArrayEncode_Int64_Wide/n=1000-4            12.53µ ± 2%   12.64µ ±  2%       ~ (p=0.414 n=20)
ArrayDecode_Int32_1B/n=10-4                419.2n ± 3%   423.4n ±  3%       ~ (p=0.344 n=20)
ArrayDecode_Int32_1B/n=100-4               531.3n ± 3%   531.3n ±  4%       ~ (p=0.815 n=20)
ArrayDecode_Int32_1B/n=1000-4              2.239µ ± 3%   2.313µ ±  3%       ~ (p=0.410 n=20)
ArrayDecode_Int32_2B/n=10-4                431.1n ± 2%   431.7n ±  1%       ~ (p=0.920 n=20)
ArrayDecode_Int32_2B/n=100-4               699.3n ± 4%   705.0n ±  2%       ~ (p=0.738 n=20)
ArrayDecode_Int32_2B/n=1000-4              4.450µ ± 3%   4.515µ ±  2%       ~ (p=0.512 n=20)
ArrayDecode_Int32_Wide/n=10-4              446.2n ± 3%   448.1n ±  4%       ~ (p=0.703 n=20)
ArrayDecode_Int32_Wide/n=100-4             892.5n ± 2%   899.4n ±  2%       ~ (p=0.057 n=20)
ArrayDecode_Int32_Wide/n=1000-4            6.661µ ± 1%   6.673µ ±  2%       ~ (p=0.703 n=20)
ArrayDecode_Int64_1B/n=10-4                389.9n ± 2%   386.1n ±  2%       ~ (p=0.478 n=20)
ArrayDecode_Int64_1B/n=100-4               527.8n ± 3%   528.1n ±  2%       ~ (p=0.473 n=20)
ArrayDecode_Int64_1B/n=1000-4              2.260µ ± 2%   2.283µ ±  2%       ~ (p=0.525 n=20)
ArrayDecode_Int64_2B/n=10-4                439.3n ± 4%   437.2n ±  2%       ~ (p=0.799 n=20)
ArrayDecode_Int64_2B/n=100-4               709.7n ± 3%   709.3n ±  4%       ~ (p=0.857 n=20)
ArrayDecode_Int64_2B/n=1000-4              4.591µ ± 2%   4.618µ ±  1%       ~ (p=0.358 n=20)
ArrayDecode_Int64_Wide/n=10-4              501.8n ± 3%   501.1n ±  3%       ~ (p=0.779 n=20)
ArrayDecode_Int64_Wide/n=100-4             1.367µ ± 1%   1.379µ ±  2%       ~ (p=0.268 n=20)
ArrayDecode_Int64_Wide/n=1000-4            11.17µ ± 2%   11.30µ ±  2%       ~ (p=0.952 n=20)
ArrayDecode_Float32/n=10-4                 378.6n ± 4%   387.3n ±  2%       ~ (p=0.159 n=20)
ArrayDecode_Float32/n=100-4                498.9n ± 3%   508.4n ±  6%       ~ (p=0.086 n=20)
ArrayDecode_Float32/n=1000-4               2.230µ ± 5%   2.255µ ±  6%       ~ (p=0.718 n=20)
ArrayDecode_Float64/n=10-4                 399.8n ± 2%   395.7n ±  2%       ~ (p=0.743 n=20)
ArrayDecode_Float64/n=100-4                536.5n ± 3%   534.7n ±  2%       ~ (p=0.654 n=20)
ArrayDecode_Float64/n=1000-4               2.560µ ± 5%   2.551µ ±  6%       ~ (p=0.693 n=20)
ArrayDecode_Bool/n=10-4                    406.8n ± 2%   419.0n ±  2%       ~ (p=0.013 n=20)
ArrayDecode_Bool/n=100-4                   673.7n ± 3%   681.6n ±  2%       ~ (p=0.298 n=20)
ArrayDecode_Bool/n=1000-4                  3.892µ ± 6%   3.986µ ±  6%       ~ (p=0.673 n=20)
ArrayDecode_String/n=10-4                  728.5n ± 4%   723.2n ±  3%       ~ (p=0.516 n=20)
ArrayDecode_String/n=100-4                 1.711µ ± 3%   1.743µ ±  3%       ~ (p=0.185 n=20)
ArrayDecode_String/n=1000-4                14.24µ ± 2%   14.08µ ±  2%       ~ (p=0.620 n=20)
UnionMapEncode/long-4                      278.9n ± 1%   277.9n ±  2%       ~ (p=0.713 n=20)
UnionMapEncode/string-4                    275.1n ± 2%   276.5n ±  3%       ~ (p=0.867 n=20)
TypeConvertersDecode/hit-4                 46.37n ± 2%   46.34n ±  2%       ~ (p=0.868 n=20)
TypeConvertersDecode/miss-4                35.55n ± 1%   35.94n ±  3%       ~ (p=0.324 n=20)
GenericDecodeWithConverter-4               644.3n ± 2%   649.3n ±  2%       ~ (p=0.883 n=20)
NullableUnionConverterDecode/ptr-4         316.3n ± 3%   318.7n ±  3%       ~ (p=0.703 n=20)
NullableUnionConverterDecode/slice-4       299.1n ± 4%   299.2n ±  4%       ~ (p=0.899 n=20)
EmbeddedValDecode-4                        121.7n ± 2%   120.7n ±  2%       ~ (p=0.119 n=20)
EmbeddedPtrDecode-4                        120.1n ± 2%   119.6n ±  2%       ~ (p=0.569 n=20)
EmbeddedValEncode-4                        122.1n ± 2%   123.0n ±  1%       ~ (p=0.920 n=20)
EmbeddedPtrEncode-4                        118.5n ± 3%   118.9n ±  3%       ~ (p=0.703 n=20)
EnumArrayTextMarshalerEncode/10-4          493.6n ± 2%   489.1n ±  2%       ~ (p=0.620 n=20)
EnumArrayTextMarshalerEncode/100-4         3.495µ ± 2%   3.574µ ±  3%       ~ (p=0.086 n=20)
EnumArrayTextMarshalerEncode/1000-4        32.87µ ± 2%   33.16µ ±  1%       ~ (p=0.640 n=20)
EnumEncode/symbols=3/index=0-4             118.3n ± 2%   116.6n ±  2%       ~ (p=0.311 n=20)
EnumEncode/symbols=3/index=2-4             122.0n ± 3%   123.0n ±  3%       ~ (p=0.753 n=20)
EnumEncode/symbols=100/index=0-4           114.8n ± 3%   115.1n ±  2%       ~ (p=0.941 n=20)
EnumEncode/symbols=100/index=99-4          497.8n ± 5%   496.2n ±  4%       ~ (p=0.698 n=20)
MapTextUnmarshalerDecode/10-4              2.056µ ± 3%   2.080µ ±  1%       ~ (p=0.292 n=20)
MapTextUnmarshalerDecode/100-4             17.36µ ± 2%   17.38µ ±  2%       ~ (p=0.952 n=20)
MapTextUnmarshalerDecode/1000-4            231.6µ ± 2%   233.4µ ±  4%       ~ (p=0.461 n=20)
MapTextMarshalerEncode/10-4                1.042µ ± 5%   1.043µ ±  3%       ~ (p=0.743 n=20)
MapTextMarshalerEncode/100-4               6.850µ ± 3%   6.993µ ±  2%       ~ (p=0.314 n=20)
MapTextMarshalerEncode/1000-4              74.44µ ± 4%   73.71µ ±  4%       ~ (p=0.620 n=20)
MapTimeKeyEncode/10-4                      1.261µ ± 2%   1.267µ ±  3%       ~ (p=0.560 n=20)
MapTimeKeyEncode/100-4                     8.739µ ± 2%   8.699µ ±  3%       ~ (p=0.779 n=20)
MapTimeKeyEncode/1000-4                    85.62µ ± 2%   83.89µ ±  2%       ~ (p=0.049 n=20)
SuperheroDecode-4                          337.9n ± 2%   342.4n ±  2%       ~ (p=0.239 n=20)
SuperheroEncode-4                          305.9n ± 2%   303.4n ±  2%       ~ (p=0.213 n=20)
PartialSuperheroDecode-4                   154.3n ± 2%   154.9n ±  3%       ~ (p=0.941 n=20)
SuperheroGenericDecode-4                   4.451µ ± 2%   4.448µ ±  4%       ~ (p=0.163 n=20)
SuperheroReadNext-4                        1.710µ ± 3%   1.714µ ±  2%       ~ (p=0.597 n=20)
SuperheroGenericEncode-4                   2.665µ ± 2%   2.652µ ±  2%       ~ (p=0.457 n=20)
SuperheroWriteFlush-4                      240.3n ± 2%   240.4n ±  1%       ~ (p=0.941 n=20)
MapDecode/n=10-4                           4.405µ ± 2%   4.388µ ±  1%       ~ (p=0.465 n=20)
MapDecode/n=50-4                           17.77µ ± 3%   17.46µ ±  1%       ~ (p=0.251 n=20)
MapDecode/n=200-4                          83.27µ ± 3%   83.16µ ±  1%       ~ (p=0.414 n=20)
MapGenericDecode/n=10-4                    13.69µ ± 2%   13.48µ ±  5%       ~ (p=0.127 n=20)
MapGenericDecode/n=50-4                    57.62µ ± 1%   57.27µ ±  3%       ~ (p=0.779 n=20)
MapGenericDecode/n=200-4                   247.9µ ± 3%   245.6µ ±  2%       ~ (p=0.414 n=20)
DecodeSlabSize/128-4                       6.111µ ± 2%   6.042µ ±  2%       ~ (p=0.147 n=20)
DecodeSlabSize/512-4                       5.388µ ± 5%   5.266µ ±  3%       ~ (p=0.064 n=20)
DecodeSlabSize/1024-4                      5.114µ ± 2%   5.198µ ±  3%       ~ (p=0.324 n=20)
DecodeSlabSize/4096-4                      5.167µ ± 6%   5.276µ ±  5%       ~ (p=0.973 n=20)
EncodeWriteBufSize/128-4                   3.924µ ± 2%   3.909µ ±  1%       ~ (p=0.723 n=20)
EncodeWriteBufSize/512-4                   3.852µ ± 2%   3.853µ ±  2%       ~ (p=0.372 n=20)
EncodeWriteBufSize/1024-4                  3.837µ ± 2%   3.876µ ±  3%       ~ (p=0.402 n=20)
EncodeWriteBufSize/4096-4                  3.832µ ± 1%   3.861µ ±  1%       ~ (p=0.234 n=20)
DecodeReadBufSize/128-4                    7.659µ ± 3%   7.674µ ±  2%       ~ (p=0.698 n=20)
DecodeReadBufSize/512-4                    5.938µ ± 7%   5.956µ ±  3%       ~ (p=0.738 n=20)
DecodeReadBufSize/1024-4                   5.838µ ± 6%   5.790µ ±  3%       ~ (p=0.478 n=20)
DecodeReadBufSize/4096-4                   6.334µ ± 5%   6.286µ ±  2%       ~ (p=0.473 n=20)
NullableUnionPtrDecode-4                   101.3n ± 5%   101.3n ±  3%       ~ (p=0.952 n=20)
NullableUnionSliceDecode-4                 112.6n ± 3%   113.4n ±  1%       ~ (p=0.857 n=20)
SkipUnionRecordDecode-4                    153.3n ± 3%   152.9n ±  2%       ~ (p=0.931 n=20)
SkipRecursiveUnionDecode-4                 485.3n ± 2%   488.4n ±  4%       ~ (p=0.542 n=20)
RecursiveRecordDecode-4                    7.420µ ± 2%   7.435µ ±  1%       ~ (p=0.758 n=20)
RecursiveArrayDecode-4                     22.24µ ± 5%   22.24µ ±  2%       ~ (p=0.947 n=20)
ResolvedRecordDecode-4                     177.5n ± 2%   178.7n ±  2%       ~ (p=0.723 n=20)
RecursiveReadNext-4                        454.2µ ± 8%   478.4µ ±  7%       ~ (p=0.989 n=20)
LargeBlockDecode/long_array-4              308.5µ ± 3%   304.9µ ±  2%       ~ (p=0.201 n=20)
LargeBlockDecode/record_array-4            2.852m ± 5%   2.689m ± 10%       ~ (p=0.678 n=20)
LargeBlockDecode/generic_array-4           8.131m ± 6%   8.089m ±  3%       ~ (p=0.883 n=20)
LargeBlockDecode/map-4                     11.45m ± 3%   11.36m ±  1%       ~ (p=0.211 n=20)
UnionConverterEncoderBuild/2-4             13.71µ ± 2%   13.69µ ±  2%       ~ (p=0.465 n=20)
UnionConverterEncoderBuild/32-4            13.71µ ± 2%   13.62µ ±  2%       ~ (p=0.602 n=20)
UnionGenericDecode-4                       1.915µ ± 2%   1.928µ ±  1%       ~ (p=0.351 n=20)
UnionGenericEncode-4                       941.1n ± 2%   943.0n ±  2%       ~ (p=0.925 n=20)
UnionMapStructDecode-4                     1.544µ ± 3%   1.564µ ±  2%       ~ (p=0.292 n=20)
UnionResolvedStructDecode/registered-4     444.4n ± 2%   445.1n ±  2%       ~ (p=0.723 n=20)
UnionResolvedStructDecode/unregistered-4   1.455µ ± 4%   1.467µ ±  3%       ~ (p=0.723 n=20)
CodecBuildDisableCaching-4                 5.867µ ± 2%   5.878µ ±  3%       ~ (p=0.909 n=20)
SchemaParse-4                              68.09µ ± 2%   67.81µ ±  2%       ~ (p=0.512 n=20)
geomean                                    1.940µ        1.944µ        +0.19%

                                │   base.txt   │              head.txt               │
                                │     B/s      │     B/s       vs base               │
ArrayEncode_Int32_1B/n=10-4       70.08Mi ± 4%   70.11Mi ± 3%       ~ (p=0.664 n=20)
ArrayEncode_Int32_1B/n=100-4      315.3Mi ± 1%   317.5Mi ± 2%       ~ (p=0.512 n=20)
ArrayEncode_Int32_1B/n=1000-4     520.9Mi ± 1%   522.0Mi ± 2%       ~ (p=0.989 n=20)
ArrayEncode_Int32_2B/n=10-4       121.5Mi ± 4%   121.3Mi ± 3%       ~ (p=0.758 n=20)
ArrayEncode_Int32_2B/n=100-4      549.6Mi ± 2%   544.8Mi ± 3%       ~ (p=0.904 n=20)
ArrayEncode_Int32_2B/n=1000-4     828.1Mi ± 2%   824.4Mi ± 2%       ~ (p=0.298 n=20)
ArrayEncode_Int32_Wide/n=10-4     185.3Mi ± 1%   188.0Mi ± 2%       ~ (p=0.157 n=20)
ArrayEncode_Int32_Wide/n=100-4    514.4Mi ± 2%   511.6Mi ± 5%       ~ (p=0.394 n=20)
ArrayEncode_Int32_Wide/n=1000-4   598.3Mi ± 2%   588.9Mi ± 4%       ~ (p=0.414 n=20)
ArrayEncode_Int64_1B/n=10-4       70.23Mi ± 3%   70.61Mi ± 3%       ~ (p=0.910 n=20)
ArrayEncode_Int64_1B/n=100-4      322.7Mi ± 2%   320.6Mi ± 2%       ~ (p=0.758 n=20)
ArrayEncode_Int64_1B/n=1000-4     517.7Mi ± 2%   518.6Mi ± 1%       ~ (p=0.862 n=20)
ArrayEncode_Int64_2B/n=10-4       122.0Mi ± 3%   122.6Mi ± 3%       ~ (p=0.640 n=20)
ArrayEncode_Int64_2B/n=100-4      545.5Mi ± 2%   554.0Mi ± 2%       ~ (p=0.482 n=20)
ArrayEncode_Int64_2B/n=1000-4     820.6Mi ± 1%   823.5Mi ± 2%       ~ (p=0.758 n=20)
ArrayEncode_Int64_Wide/n=10-4     284.0Mi ± 1%   283.0Mi ± 1%       ~ (p=0.836 n=20)
ArrayEncode_Int64_Wide/n=100-4    567.0Mi ± 2%   563.9Mi ± 3%       ~ (p=0.265 n=20)
ArrayEncode_Int64_Wide/n=1000-4   612.3Mi ± 2%   606.7Mi ± 2%       ~ (p=0.414 n=20)
ArrayDecode_Int32_1B/n=10-4       29.57Mi ± 3%   29.28Mi ± 3%       ~ (p=0.344 n=20)
ArrayDecode_Int32_1B/n=100-4      188.5Mi ± 3%   188.5Mi ± 4%       ~ (p=0.815 n=20)
ArrayDecode_Int32_1B/n=1000-4     443.4Mi ± 3%   429.3Mi ± 3%       ~ (p=0.410 n=20)
ArrayDecode_Int32_2B/n=10-4       50.88Mi ± 2%   50.81Mi ± 1%       ~ (p=0.920 n=20)
ArrayDecode_Int32_2B/n=100-4      279.6Mi ± 4%   277.3Mi ± 2%       ~ (p=0.738 n=20)
ArrayDecode_Int32_2B/n=1000-4     437.4Mi ± 3%   431.2Mi ± 2%       ~ (p=0.512 n=20)
ArrayDecode_Int32_Wide/n=10-4     91.91Mi ± 3%   91.53Mi ± 4%       ~ (p=0.703 n=20)
ArrayDecode_Int32_Wide/n=100-4    432.7Mi ± 2%   429.4Mi ± 2%       ~ (p=0.060 n=20)
ArrayDecode_Int32_Wide/n=1000-4   578.6Mi ± 1%   577.6Mi ± 2%       ~ (p=0.703 n=20)
ArrayDecode_Int64_1B/n=10-4       31.79Mi ± 2%   32.11Mi ± 2%       ~ (p=0.478 n=20)
ArrayDecode_Int64_1B/n=100-4      189.7Mi ± 3%   189.6Mi ± 2%       ~ (p=0.478 n=20)
ArrayDecode_Int64_1B/n=1000-4     439.2Mi ± 2%   435.0Mi ± 3%       ~ (p=0.529 n=20)
ArrayDecode_Int64_2B/n=10-4       49.93Mi ± 4%   50.18Mi ± 2%       ~ (p=0.784 n=20)
ArrayDecode_Int64_2B/n=100-4      275.5Mi ± 3%   275.6Mi ± 4%       ~ (p=0.857 n=20)
ArrayDecode_Int64_2B/n=1000-4     424.0Mi ± 2%   421.5Mi ± 1%       ~ (p=0.358 n=20)
ArrayDecode_Int64_Wide/n=10-4     159.6Mi ± 3%   159.9Mi ± 3%       ~ (p=0.779 n=20)
ArrayDecode_Int64_Wide/n=100-4    561.5Mi ± 1%   556.6Mi ± 2%       ~ (p=0.289 n=20)
ArrayDecode_Int64_Wide/n=1000-4   686.3Mi ± 2%   678.8Mi ± 2%       ~ (p=0.952 n=20)
ArrayDecode_Float32/n=10-4        108.3Mi ± 4%   105.9Mi ± 2%       ~ (p=0.157 n=20)
ArrayDecode_Float32/n=100-4       774.3Mi ± 3%   759.7Mi ± 6%       ~ (p=0.086 n=20)
ArrayDecode_Float32/n=1000-4      1.687Gi ± 5%   1.670Gi ± 7%       ~ (p=0.718 n=20)
ArrayDecode_Float64/n=10-4        200.4Mi ± 2%   202.4Mi ± 2%       ~ (p=0.743 n=20)
ArrayDecode_Float64/n=100-4       1.397Gi ± 3%   1.402Gi ± 2%       ~ (p=0.659 n=20)
ArrayDecode_Float64/n=1000-4      2.925Gi ± 5%   2.936Gi ± 6%       ~ (p=0.718 n=20)
ArrayDecode_Bool/n=10-4           30.47Mi ± 2%   29.59Mi ± 2%       ~ (p=0.013 n=20)
ArrayDecode_Bool/n=100-4          148.6Mi ± 3%   146.9Mi ± 2%       ~ (p=0.298 n=20)
ArrayDecode_Bool/n=1000-4         255.3Mi ± 6%   249.0Mi ± 7%       ~ (p=0.678 n=20)
ArrayDecode_String/n=10-4         96.86Mi ± 4%   97.58Mi ± 3%       ~ (p=0.512 n=20)
ArrayDecode_String/n=100-4        443.1Mi ± 3%   435.1Mi ± 3%       ~ (p=0.174 n=20)
ArrayDecode_String/n=1000-4       597.9Mi ± 2%   605.1Mi ± 2%       ~ (p=0.620 n=20)
NullableUnionPtrDecode-4          18.83Mi ± 5%   18.83Mi ± 3%       ~ (p=0.963 n=20)
NullableUnionSliceDecode-4        59.27Mi ± 3%   58.87Mi ± 2%       ~ (p=0.867 n=20)
SkipUnionRecordDecode-4           105.7Mi ± 3%   106.0Mi ± 2%       ~ (p=0.952 n=20)
SkipRecursiveUnionDecode-4        66.82Mi ± 2%   66.40Mi ± 4%       ~ (p=0.547 n=20)
RecursiveArrayDecode-4            42.15Mi ± 5%   42.14Mi ± 2%       ~ (p=0.931 n=20)
ResolvedRecordDecode-4            59.10Mi ± 2%   58.71Mi ± 2%       ~ (p=0.713 n=20)
geomean                           232.1Mi        231.2Mi       -0.41%

                                         │    base.txt     │                head.txt                │
                                         │      B/op       │     B/op       vs base                 │
ArrayEncode_Int32_1B/n=10-4                  40.00 ±  0%       40.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=100-4                 136.0 ±  0%       136.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=1000-4              1.148Ki ±  0%     1.148Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=10-4                  48.00 ±  0%       48.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=100-4                 232.0 ±  0%       232.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=1000-4              2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=0.605 n=20)
ArrayEncode_Int32_Wide/n=10-4                72.00 ±  0%       72.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=100-4               440.0 ±  0%       440.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=1000-4            4.023Ki ±  0%     4.023Ki ±  0%       ~ (p=1.000 n=20)
ArrayEncode_Int64_1B/n=10-4                  40.00 ±  0%       40.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=100-4                 136.0 ±  0%       136.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=1000-4              1.148Ki ±  0%     1.148Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=10-4                  48.00 ±  0%       48.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=100-4                 232.0 ±  0%       232.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=1000-4              2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=0.522 n=20)
ArrayEncode_Int64_Wide/n=10-4                120.0 ±  0%       120.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=100-4               920.0 ±  0%       920.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=1000-4            8.024Ki ±  0%     8.024Ki ±  0%       ~ (p=0.509 n=20)
ArrayDecode_Int32_1B/n=10-4                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=100-4                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=1000-4                809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=10-4                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=100-4                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=1000-4                810.0 ±  0%       810.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Int32_Wide/n=10-4                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=100-4               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=1000-4              811.0 ±  0%       811.0 ±  0%       ~ (p=0.487 n=20)
ArrayDecode_Int64_1B/n=10-4                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=100-4                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=1000-4                810.0 ±  0%       810.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Int64_2B/n=10-4                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=100-4                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=1000-4                813.0 ±  0%       812.0 ±  0%       ~ (p=0.752 n=20)
ArrayDecode_Int64_Wide/n=10-4                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=100-4               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=1000-4              820.0 ±  0%       820.0 ±  0%       ~ (p=0.930 n=20)
ArrayDecode_Float32/n=10-4                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=100-4                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=1000-4                 809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=10-4                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=100-4                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=1000-4                 810.0 ±  0%       810.0 ±  0%       ~ (p=0.577 n=20)
ArrayDecode_Bool/n=10-4                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=100-4                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=1000-4                    808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_String/n=10-4                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=100-4                 1.797Ki ±  0%     1.797Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=1000-4                8.935Ki ±  0%     8.934Ki ±  0%       ~ (p=0.467 n=20)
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
EnumArrayTextMarshalerEncode/1000-4        4.277Ki ±  0%     4.277Ki ±  0%       ~ (p=0.798 n=20)
EnumEncode/symbols=3/index=0-4               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=3/index=2-4               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=0-4             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=99-4            18.00 ±  0%       18.00 ±  0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/10-4                642.0 ±  0%       642.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/100-4             4.882Ki ±  0%     4.882Ki ±  0%       ~ (p=0.850 n=20)
MapTextUnmarshalerDecode/1000-4            96.81Ki ±  0%     96.81Ki ±  0%       ~ (p=0.590 n=20)
MapTextMarshalerEncode/10-4                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/100-4               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/1000-4              14.10Ki ±  0%     14.10Ki ±  0%       ~ (p=0.379 n=20)
MapTimeKeyEncode/10-4                        440.0 ±  0%       440.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTimeKeyEncode/100-4                     2.464Ki ±  0%     2.464Ki ±  0%       ~ (p=1.000 n=20)
MapTimeKeyEncode/1000-4                    24.60Ki ±  0%     24.59Ki ±  0%  -0.08% (p=0.001 n=20)
SuperheroDecode-4                            47.00 ±  0%       47.00 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroEncode-4                            112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=20) ¹
PartialSuperheroDecode-4                     9.000 ±  0%       9.000 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroGenericDecode-4                   1.992Ki ±  0%     1.992Ki ±  0%       ~ (p=0.231 n=20)
SuperheroReadNext-4                        1.624Ki ±  0%     1.624Ki ±  0%       ~ (p=1.000 n=20) ¹
SuperheroGenericEncode-4                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroWriteFlush-4                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
MapDecode/n=10-4                           2.718Ki ±  0%     2.718Ki ±  0%       ~ (p=1.000 n=20) ¹
MapDecode/n=50-4                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=1.000 n=20)
MapDecode/n=200-4                          54.64Ki ±  0%     54.63Ki ±  0%       ~ (p=0.164 n=20)
MapGenericDecode/n=10-4                    7.734Ki ±  0%     7.734Ki ±  0%       ~ (p=0.273 n=20)
MapGenericDecode/n=50-4                    34.14Ki ±  0%     34.14Ki ±  0%       ~ (p=0.135 n=20)
MapGenericDecode/n=200-4                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.216 n=20)
DecodeSlabSize/128-4                       3.128Ki ±  0%     3.128Ki ±  0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/512-4                       2.634Ki ±  0%     2.634Ki ±  0%       ~ (p=1.000 n=20)
DecodeSlabSize/1024-4                      2.566Ki ±  0%     2.566Ki ±  0%       ~ (p=1.000 n=20)
DecodeSlabSize/4096-4                      2.560Ki ±  0%     2.560Ki ±  0%       ~ (p=1.000 n=20)
EncodeWriteBufSize/128-4                     3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=20)
EncodeWriteBufSize/512-4                     2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/1024-4                    2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=20)
EncodeWriteBufSize/4096-4                    0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/128-4                    4.073Ki ±  0%     4.073Ki ±  0%       ~ (p=1.000 n=20)
DecodeReadBufSize/512-4                    3.916Ki ±  0%     3.916Ki ±  0%       ~ (p=1.000 n=20)
DecodeReadBufSize/1024-4                   4.322Ki ±  0%     4.322Ki ±  0%       ~ (p=0.605 n=20)
DecodeReadBufSize/4096-4                   7.291Ki ±  0%     7.291Ki ±  0%       ~ (p=0.605 n=20)
NullableUnionPtrDecode-4                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
NullableUnionSliceDecode-4                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=20) ¹
SkipUnionRecordDecode-4                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=20) ¹
SkipRecursiveUnionDecode-4                   2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=20) ¹
RecursiveRecordDecode-4                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=20) ¹
RecursiveArrayDecode-4                     11.38Ki ±  0%     11.38Ki ±  0%       ~ (p=1.000 n=20)
ResolvedRecordDecode-4                       3.000 ± 33%       3.000 ± 33%       ~ (p=1.000 n=20)
RecursiveReadNext-4                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.909 n=20)
LargeBlockDecode/long_array-4              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=0.273 n=20)
LargeBlockDecode/record_array-4            2.290Mi ±  0%     2.290Mi ±  0%       ~ (p=0.378 n=20)
LargeBlockDecode/generic_array-4           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.514 n=20)
LargeBlockDecode/map-4                     4.564Mi ±  0%     4.565Mi ±  0%       ~ (p=0.576 n=20)
UnionConverterEncoderBuild/2-4             8.429Ki ±  0%     8.428Ki ±  0%       ~ (p=0.877 n=20)
UnionConverterEncoderBuild/32-4            8.434Ki ±  0%     8.433Ki ±  0%       ~ (p=0.931 n=20)
UnionGenericDecode-4                       1.249Ki ±  0%     1.249Ki ±  0%       ~ (p=1.000 n=20) ¹
UnionGenericEncode-4                         24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=20) ¹
UnionMapStructDecode-4                       911.0 ±  0%       911.0 ±  0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/registered-4       111.0 ±  0%       111.0 ±  0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/unregistered-4     895.0 ±  0%       895.0 ±  0%       ~ (p=1.000 n=20) ¹
CodecBuildDisableCaching-4                 3.767Ki ±  0%     3.767Ki ±  0%       ~ (p=1.000 n=20) ¹
SchemaParse-4                              39.93Ki ±  0%     39.94Ki ±  0%       ~ (p=0.225 n=20)
geomean                                                  ²                  -0.00%                ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                         │   base.txt    │               head.txt                │
                                         │   allocs/op   │  allocs/op    vs base                 │
ArrayEncode_Int32_1B/n=10-4                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=100-4                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=1000-4               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=10-4                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=100-4                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=1000-4               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=10-4               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=100-4              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=1000-4             2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=10-4                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=100-4                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=1000-4               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=10-4                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=100-4                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=1000-4               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=10-4               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=100-4              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=1000-4             2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=10-4                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=100-4                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=1000-4               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=10-4                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=100-4                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=1000-4               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=10-4               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=100-4              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=1000-4             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=10-4                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=100-4                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=1000-4               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=10-4                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=100-4                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=1000-4               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=10-4               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=100-4              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=1000-4             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=10-4                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=100-4                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=1000-4                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=10-4                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=100-4                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=1000-4                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=10-4                     4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=100-4                    4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=1000-4                   4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=10-4                   5.000 ± 0%      5.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=100-4                  6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=1000-4                 27.00 ± 0%      27.00 ±  0%       ~ (p=1.000 n=20) ¹
UnionMapEncode/long-4                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=20) ¹
UnionMapEncode/string-4                     1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=20) ¹
TypeConvertersDecode/hit-4                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
TypeConvertersDecode/miss-4                 0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
GenericDecodeWithConverter-4                8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=20) ¹
NullableUnionConverterDecode/ptr-4          3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=20) ¹
NullableUnionConverterDecode/slice-4        2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
EmbeddedValDecode-4                         0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
EmbeddedPtrDecode-4                         0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
EmbeddedValEncode-4                         1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=20) ¹
EmbeddedPtrEncode-4                         1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/10-4           12.00 ± 0%      12.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/100-4          102.0 ± 0%      102.0 ±  0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/1000-4        1.002k ± 0%     1.002k ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=3/index=0-4              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=3/index=2-4              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=0-4            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=99-4           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/10-4               36.00 ± 0%      36.00 ±  0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/100-4              306.0 ± 0%      306.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/1000-4            3.019k ± 0%     3.019k ±  0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/10-4                 14.00 ± 0%      14.00 ±  0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/100-4                104.0 ± 0%      104.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/1000-4              1.004k ± 0%     1.004k ±  0%       ~ (p=1.000 n=20) ¹
MapTimeKeyEncode/10-4                       4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
MapTimeKeyEncode/100-4                      4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
MapTimeKeyEncode/1000-4                     4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroDecode-4                           0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroEncode-4                           1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=20) ¹
PartialSuperheroDecode-4                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroGenericDecode-4                    60.00 ± 0%      60.00 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroReadNext-4                         28.00 ± 0%      28.00 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroGenericEncode-4                    1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroWriteFlush-4                       0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
MapDecode/n=10-4                            56.00 ± 0%      56.00 ±  0%       ~ (p=1.000 n=20) ¹
MapDecode/n=50-4                            218.0 ± 0%      218.0 ±  0%       ~ (p=1.000 n=20) ¹
MapDecode/n=200-4                           830.0 ± 0%      830.0 ±  0%       ~ (p=1.000 n=20) ¹
MapGenericDecode/n=10-4                     176.0 ± 0%      176.0 ±  0%       ~ (p=1.000 n=20) ¹
MapGenericDecode/n=50-4                     778.0 ± 0%      778.0 ±  0%       ~ (p=1.000 n=20) ¹
MapGenericDecode/n=200-4                   3.040k ± 0%     3.040k ±  0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/128-4                        25.00 ± 0%      25.00 ±  0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/512-4                        5.000 ± 0%      5.000 ±  0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/1024-4                       2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/4096-4                       0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/128-4                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/512-4                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/1024-4                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/4096-4                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/128-4                     28.00 ± 0%      28.00 ±  0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/512-4                     11.00 ± 0%      11.00 ±  0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/1024-4                    8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/4096-4                    7.000 ± 0%      7.000 ±  0%       ~ (p=1.000 n=20) ¹
NullableUnionPtrDecode-4                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
NullableUnionSliceDecode-4                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
SkipUnionRecordDecode-4                     0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
SkipRecursiveUnionDecode-4                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
RecursiveRecordDecode-4                     100.0 ± 0%      100.0 ±  0%       ~ (p=1.000 n=20) ¹
RecursiveArrayDecode-4                      122.0 ± 0%      122.0 ±  0%       ~ (p=1.000 n=20) ¹
ResolvedRecordDecode-4                      0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=20) ¹
RecursiveReadNext-4                        4.398k ± 0%     4.398k ±  0%       ~ (p=1.000 n=20) ¹
LargeBlockDecode/long_array-4               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=20) ¹
LargeBlockDecode/record_array-4             7.000 ± 0%      7.000 ± 14%       ~ (p=0.308 n=20)
LargeBlockDecode/generic_array-4           100.0k ± 0%     100.0k ±  0%       ~ (p=0.605 n=20)
LargeBlockDecode/map-4                     100.8k ± 0%     100.8k ±  0%       ~ (p=0.158 n=20)
UnionConverterEncoderBuild/2-4              201.0 ± 0%      201.0 ±  0%       ~ (p=1.000 n=20)
UnionConverterEncoderBuild/32-4             201.0 ± 0%      201.0 ±  0%       ~ (p=1.000 n=20)
UnionGenericDecode-4                        24.00 ± 0%      24.00 ±  0%       ~ (p=1.000 n=20) ¹
UnionGenericEncode-4                        1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=20) ¹
UnionMapStructDecode-4                      19.00 ± 0%      19.00 ±  0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/registered-4      3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/unregistered-4    17.00 ± 0%      17.00 ±  0%       ~ (p=1.000 n=20) ¹
CodecBuildDisableCaching-4                  70.00 ± 0%      70.00 ±  0%       ~ (p=1.000 n=20) ¹
SchemaParse-4                               738.0 ± 0%      738.0 ±  0%       ~ (p=1.000 n=20) ¹
geomean                                                ²                 +0.00%                ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                  │  base.txt   │              head.txt              │
                                  │   sec/op    │   sec/op     vs base               │
DeflateEncode-4                     149.6µ ± 1%   147.8µ ± 1%       ~ (p=0.208 n=20)
ZstdEncodeDecodeLowEntropyLong-4    12.12µ ± 3%   12.24µ ± 2%       ~ (p=0.314 n=20)
ZstdEncodeDecodeHighEntropyLong-4   10.33µ ± 4%   10.48µ ± 4%       ~ (p=0.194 n=20)
geomean                             26.55µ        26.66µ       +0.42%

                                  │   base.txt   │              head.txt               │
                                  │     B/op     │     B/op      vs base               │
DeflateEncode-4                     14.67Ki ± 2%   14.92Ki ± 3%       ~ (p=0.432 n=20)
ZstdEncodeDecodeLowEntropyLong-4    21.54Ki ± 1%   21.58Ki ± 0%       ~ (p=0.387 n=20)
ZstdEncodeDecodeHighEntropyLong-4   33.04Ki ± 0%   33.16Ki ± 0%       ~ (p=0.218 n=20)
geomean                             21.85Ki        22.02Ki       +0.74%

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
Crc64/64KB-4         166.9µ ± 1%   166.7µ ± 1%       ~ (p=0.925 n=20)
Crc64/4KB-4          10.33µ ± 1%   10.34µ ± 2%       ~ (p=0.588 n=20)
Crc64/1KB-4          2.581µ ± 1%   2.573µ ± 1%       ~ (p=0.128 n=20)
Sum/BigEndian-4      10.65µ ± 0%   10.63µ ± 1%       ~ (p=0.425 n=20)
Sum/LittleEndian-4   10.65µ ± 0%   10.68µ ± 0%       ~ (p=0.172 n=20)
geomean              13.82µ        13.82µ       -0.04%

                   │   base.txt   │              head.txt               │
                   │     B/s      │     B/s       vs base               │
Crc64/64KB-4         374.5Mi ± 1%   375.0Mi ± 1%       ~ (p=0.910 n=20)
Crc64/4KB-4          378.3Mi ± 1%   377.8Mi ± 2%       ~ (p=0.597 n=20)
Crc64/1KB-4          378.3Mi ± 1%   379.6Mi ± 1%       ~ (p=0.126 n=20)
Sum/BigEndian-4      366.8Mi ± 0%   367.3Mi ± 1%       ~ (p=0.425 n=20)
Sum/LittleEndian-4   366.8Mi ± 0%   365.8Mi ± 0%       ~ (p=0.172 n=20)
geomean              372.9Mi        373.1Mi       +0.04%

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
EncodeSmall-4          112.8n ± 3%   111.7n ± 3%       ~ (p=0.713 n=20)
EncodeRecord-4         134.0n ± 1%   133.9n ± 2%       ~ (p=0.763 n=20)
AppendEncodeSmall-4    87.10n ± 1%   88.53n ± 2%       ~ (p=0.490 n=20)
AppendEncodeRecord-4   112.0n ± 1%   111.9n ± 3%       ~ (p=0.784 n=20)
geomean                110.2n        110.3n       +0.11%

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
