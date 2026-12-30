## Benchmark report

**No change over 5%**

`f9476b6` (base) vs `f9476b6` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: AMD EPYC 9V74 80-Core Processor                
                                         │   base.txt    │              head.txt               │
                                         │    sec/op     │    sec/op     vs base               │
ArrayEncode_Int32_1B/n=10-4                 135.9n ±  2%   135.8n ±  1%       ~ (p=0.673 n=20)
ArrayEncode_Int32_1B/n=100-4                217.0n ±  1%   214.9n ±  2%       ~ (p=0.542 n=20)
ArrayEncode_Int32_1B/n=1000-4               1.253µ ±  2%   1.254µ ±  1%       ~ (p=0.878 n=20)
ArrayEncode_Int32_2B/n=10-4                 138.8n ±  1%   137.0n ±  4%       ~ (p=0.425 n=20)
ArrayEncode_Int32_2B/n=100-4                256.7n ±  9%   259.1n ±  7%       ~ (p=0.909 n=20)
ArrayEncode_Int32_2B/n=1000-4               1.692µ ± 12%   1.720µ ± 10%       ~ (p=0.327 n=20)
ArrayEncode_Int32_Wide/n=10-4               167.8n ±  3%   166.3n ±  1%       ~ (p=0.507 n=20)
ArrayEncode_Int32_Wide/n=100-4              556.4n ±  5%   557.5n ±  4%       ~ (p=0.410 n=20)
ArrayEncode_Int32_Wide/n=1000-4             4.747µ ±  8%   4.812µ ±  9%       ~ (p=0.253 n=20)
ArrayEncode_Int64_1B/n=10-4                 132.6n ±  1%   132.6n ±  2%       ~ (p=0.909 n=20)
ArrayEncode_Int64_1B/n=100-4                211.9n ±  3%   214.7n ±  2%       ~ (p=0.984 n=20)
ArrayEncode_Int64_1B/n=1000-4               1.278µ ±  3%   1.271µ ±  3%       ~ (p=0.673 n=20)
ArrayEncode_Int64_2B/n=10-4                 137.8n ±  2%   137.9n ±  2%       ~ (p=0.763 n=20)
ArrayEncode_Int64_2B/n=100-4                264.6n ±  5%   258.3n ±  7%       ~ (p=0.417 n=20)
ArrayEncode_Int64_2B/n=1000-4               1.751µ ± 10%   1.782µ ±  8%       ~ (p=0.963 n=20)
ArrayEncode_Int64_Wide/n=10-4               197.2n ±  3%   197.3n ±  3%       ~ (p=0.703 n=20)
ArrayEncode_Int64_Wide/n=100-4              827.9n ±  3%   838.8n ±  4%       ~ (p=0.429 n=20)
ArrayEncode_Int64_Wide/n=1000-4             7.439µ ±  3%   7.402µ ±  3%       ~ (p=0.779 n=20)
ArrayDecode_Int32_1B/n=10-4                 318.6n ±  5%   316.1n ±  2%       ~ (p=0.551 n=20)
ArrayDecode_Int32_1B/n=100-4                388.1n ±  3%   389.7n ±  3%       ~ (p=0.395 n=20)
ArrayDecode_Int32_1B/n=1000-4               1.637µ ±  3%   1.635µ ±  3%       ~ (p=0.825 n=20)
ArrayDecode_Int32_2B/n=10-4                 321.6n ±  2%   324.9n ±  2%       ~ (p=0.815 n=20)
ArrayDecode_Int32_2B/n=100-4                516.8n ±  2%   516.1n ±  2%       ~ (p=0.925 n=20)
ArrayDecode_Int32_2B/n=1000-4               3.302µ ±  1%   3.312µ ±  1%       ~ (p=0.899 n=20)
ArrayDecode_Int32_Wide/n=10-4               334.7n ±  4%   336.6n ±  2%       ~ (p=0.664 n=20)
ArrayDecode_Int32_Wide/n=100-4              667.6n ±  3%   670.0n ±  1%       ~ (p=0.753 n=20)
ArrayDecode_Int32_Wide/n=1000-4             5.321µ ±  1%   5.274µ ±  2%       ~ (p=0.380 n=20)
ArrayDecode_Int64_1B/n=10-4                 327.1n ±  3%   322.2n ±  3%       ~ (p=0.253 n=20)
ArrayDecode_Int64_1B/n=100-4                402.1n ±  2%   401.6n ±  4%       ~ (p=0.664 n=20)
ArrayDecode_Int64_1B/n=1000-4               1.630µ ±  2%   1.619µ ±  2%       ~ (p=0.743 n=20)
ArrayDecode_Int64_2B/n=10-4                 332.9n ±  4%   332.1n ±  2%       ~ (p=0.856 n=20)
ArrayDecode_Int64_2B/n=100-4                534.5n ±  3%   526.8n ±  5%       ~ (p=0.738 n=20)
ArrayDecode_Int64_2B/n=1000-4               3.429µ ±  3%   3.414µ ±  2%       ~ (p=1.000 n=20)
ArrayDecode_Int64_Wide/n=10-4               371.1n ±  4%   377.9n ±  4%       ~ (p=0.841 n=20)
ArrayDecode_Int64_Wide/n=100-4              1.080µ ±  2%   1.085µ ±  4%       ~ (p=0.372 n=20)
ArrayDecode_Int64_Wide/n=1000-4             9.267µ ±  2%   9.305µ ±  1%       ~ (p=0.324 n=20)
ArrayDecode_Float32/n=10-4                  297.6n ±  3%   298.2n ±  1%       ~ (p=0.223 n=20)
ArrayDecode_Float32/n=100-4                 386.7n ±  2%   390.2n ±  4%       ~ (p=0.758 n=20)
ArrayDecode_Float32/n=1000-4                1.974µ ± 18%   1.966µ ± 18%       ~ (p=0.963 n=20)
ArrayDecode_Float64/n=10-4                  305.2n ±  3%   308.1n ±  3%       ~ (p=0.753 n=20)
ArrayDecode_Float64/n=100-4                 439.5n ±  8%   422.2n ±  5%       ~ (p=0.046 n=20)
ArrayDecode_Float64/n=1000-4                2.031µ ± 14%   2.097µ ± 19%       ~ (p=1.000 n=20)
ArrayDecode_Bool/n=10-4                     318.5n ±  2%   322.4n ±  2%       ~ (p=0.490 n=20)
ArrayDecode_Bool/n=100-4                    501.8n ±  2%   510.0n ±  2%       ~ (p=0.194 n=20)
ArrayDecode_Bool/n=1000-4                   2.886µ ±  2%   2.931µ ±  3%       ~ (p=0.256 n=20)
ArrayDecode_String/n=10-4                   560.5n ±  4%   579.2n ±  4%       ~ (p=0.199 n=20)
ArrayDecode_String/n=100-4                  1.373µ ±  2%   1.362µ ±  3%       ~ (p=0.931 n=20)
ArrayDecode_String/n=1000-4                 11.19µ ±  3%   11.08µ ±  4%       ~ (p=0.738 n=20)
UnionMapEncode/long-4                       216.0n ±  1%   214.4n ±  1%       ~ (p=0.256 n=20)
UnionMapEncode/string-4                     208.2n ±  2%   208.1n ±  2%       ~ (p=0.703 n=20)
TypeConvertersDecode/hit-4                  36.27n ±  2%   36.03n ±  2%       ~ (p=0.570 n=20)
TypeConvertersDecode/miss-4                 27.46n ±  3%   27.38n ±  3%       ~ (p=0.931 n=20)
GenericDecodeWithConverter-4                464.3n ±  2%   462.6n ±  2%       ~ (p=0.640 n=20)
NullableUnionConverterDecode/ptr-4          227.6n ±  3%   225.2n ±  5%       ~ (p=0.551 n=20)
NullableUnionConverterDecode/slice-4        218.8n ±  4%   218.0n ±  2%       ~ (p=0.899 n=20)
EmbeddedValDecode-4                         101.3n ±  1%   101.8n ±  1%       ~ (p=0.465 n=20)
EmbeddedPtrDecode-4                         103.3n ±  2%   102.5n ±  1%       ~ (p=0.888 n=20)
EmbeddedValEncode-4                         102.0n ±  2%   101.0n ±  3%       ~ (p=0.516 n=20)
EmbeddedPtrEncode-4                         103.9n ±  1%   103.8n ±  2%       ~ (p=0.457 n=20)
EnumArrayTextMarshalerEncode/10-4           369.1n ±  2%   371.6n ±  2%       ~ (p=0.820 n=20)
EnumArrayTextMarshalerEncode/100-4          2.566µ ±  2%   2.572µ ±  2%       ~ (p=0.846 n=20)
EnumArrayTextMarshalerEncode/1000-4         24.75µ ±  2%   24.94µ ±  2%       ~ (p=0.659 n=20)
EnumEncode/symbols=3/index=0-4             100.40n ±  1%   99.58n ±  2%       ~ (p=0.433 n=20)
EnumEncode/symbols=3/index=2-4              102.7n ±  1%   102.1n ±  1%       ~ (p=0.372 n=20)
EnumEncode/symbols=100/index=0-4            98.64n ±  2%   98.25n ±  1%       ~ (p=0.867 n=20)
EnumEncode/symbols=100/index=99-4           368.8n ±  3%   368.6n ±  3%       ~ (p=0.763 n=20)
MapTextUnmarshalerDecode/10-4               1.475µ ±  1%   1.463µ ±  1%       ~ (p=0.119 n=20)
MapTextUnmarshalerDecode/100-4              12.27µ ±  2%   12.29µ ±  2%       ~ (p=0.947 n=20)
MapTextUnmarshalerDecode/1000-4             162.9µ ±  1%   162.3µ ±  1%       ~ (p=0.799 n=20)
MapTextMarshalerEncode/10-4                 764.4n ±  3%   773.0n ±  1%       ~ (p=0.014 n=20)
MapTextMarshalerEncode/100-4                4.915µ ±  3%   4.888µ ±  2%       ~ (p=0.597 n=20)
MapTextMarshalerEncode/1000-4               54.36µ ±  4%   52.33µ ±  2%       ~ (p=0.026 n=20)
MapTimeKeyEncode/10-4                       893.9n ±  8%   932.1n ±  4%       ~ (p=0.121 n=20)
MapTimeKeyEncode/100-4                      6.577µ ±  1%   6.594µ ±  4%       ~ (p=0.507 n=20)
MapTimeKeyEncode/1000-4                     65.91µ ±  2%   65.75µ ±  3%       ~ (p=0.242 n=20)
SuperheroDecode-4                           255.8n ±  1%   255.6n ±  1%       ~ (p=0.920 n=20)
SuperheroEncode-4                           230.1n ±  2%   230.3n ±  3%       ~ (p=0.941 n=20)
PartialSuperheroDecode-4                    124.6n ±  1%   123.7n ±  2%       ~ (p=0.425 n=20)
SuperheroGenericDecode-4                    3.208µ ±  3%   3.211µ ±  2%       ~ (p=0.262 n=20)
SuperheroReadNext-4                         1.219µ ±  2%   1.213µ ±  4%       ~ (p=0.815 n=20)
SuperheroGenericEncode-4                    1.965µ ±  2%   1.974µ ±  2%       ~ (p=0.465 n=20)
SuperheroWriteFlush-4                       178.4n ±  1%   178.6n ±  1%       ~ (p=0.952 n=20)
MapDecode/n=10-4                            3.314µ ±  2%   3.321µ ±  2%       ~ (p=0.984 n=20)
MapDecode/n=50-4                            13.43µ ±  2%   13.18µ ±  1%       ~ (p=0.211 n=20)
MapDecode/n=200-4                           62.66µ ±  1%   62.33µ ±  2%       ~ (p=0.820 n=20)
MapGenericDecode/n=10-4                     10.19µ ±  2%   10.19µ ±  1%       ~ (p=0.862 n=20)
MapGenericDecode/n=50-4                     41.76µ ±  4%   41.67µ ±  3%       ~ (p=0.820 n=20)
MapGenericDecode/n=200-4                    176.4µ ±  2%   176.9µ ±  2%       ~ (p=0.904 n=20)
DecodeSlabSize/128-4                        4.622µ ±  3%   4.645µ ±  1%       ~ (p=0.723 n=20)
DecodeSlabSize/512-4                        4.086µ ±  1%   4.105µ ±  2%       ~ (p=0.144 n=20)
DecodeSlabSize/1024-4                       4.074µ ±  3%   4.026µ ±  2%       ~ (p=0.311 n=20)
DecodeSlabSize/4096-4                       4.016µ ±  2%   3.977µ ±  3%       ~ (p=0.825 n=20)
EncodeWriteBufSize/128-4                    2.839µ ±  2%   2.809µ ±  2%       ~ (p=0.683 n=20)
EncodeWriteBufSize/512-4                    2.780µ ±  2%   2.780µ ±  3%       ~ (p=0.931 n=20)
EncodeWriteBufSize/1024-4                   2.779µ ±  1%   2.785µ ±  2%       ~ (p=0.877 n=20)
EncodeWriteBufSize/4096-4                   2.768µ ±  3%   2.778µ ±  1%       ~ (p=0.995 n=20)
DecodeReadBufSize/128-4                     5.435µ ±  1%   5.494µ ±  2%       ~ (p=0.033 n=20)
DecodeReadBufSize/512-4                     4.563µ ±  2%   4.609µ ±  2%       ~ (p=0.482 n=20)
DecodeReadBufSize/1024-4                    4.466µ ±  1%   4.525µ ±  2%       ~ (p=0.136 n=20)
DecodeReadBufSize/4096-4                    4.862µ ±  2%   4.944µ ±  2%       ~ (p=0.402 n=20)
NullableUnionPtrDecode-4                    86.11n ±  1%   85.67n ±  1%       ~ (p=0.239 n=20)
NullableUnionSliceDecode-4                  96.62n ±  1%   95.92n ±  3%       ~ (p=0.664 n=20)
SkipUnionRecordDecode-4                     121.8n ±  2%   122.9n ±  2%       ~ (p=0.909 n=20)
SkipRecursiveUnionDecode-4                  385.4n ±  1%   381.4n ±  1%       ~ (p=0.029 n=20)
RecursiveRecordDecode-4                     5.915µ ±  1%   5.881µ ±  1%       ~ (p=0.441 n=20)
RecursiveArrayDecode-4                      16.54µ ±  2%   16.30µ ±  2%       ~ (p=0.231 n=20)
ResolvedRecordDecode-4                      149.8n ±  2%   148.1n ±  1%       ~ (p=0.654 n=20)
RecursiveReadNext-4                         362.5µ ±  4%   350.8µ ±  6%       ~ (p=0.165 n=20)
LargeBlockDecode/long_array-4               226.5µ ±  4%   231.9µ ±  2%       ~ (p=0.327 n=20)
LargeBlockDecode/record_array-4             2.127m ±  6%   2.068m ±  7%       ~ (p=0.495 n=20)
LargeBlockDecode/generic_array-4            5.877m ±  3%   5.796m ±  3%       ~ (p=0.565 n=20)
LargeBlockDecode/map-4                      10.23m ± 10%   10.52m ± 10%       ~ (p=0.799 n=20)
UnionConverterEncoderBuild/2-4              10.66µ ±  1%   10.37µ ±  2%       ~ (p=0.025 n=20)
UnionConverterEncoderBuild/32-4             10.36µ ±  3%   10.24µ ±  1%       ~ (p=0.277 n=20)
UnionGenericDecode-4                        1.392µ ±  2%   1.376µ ±  2%       ~ (p=0.311 n=20)
UnionGenericEncode-4                        722.3n ±  2%   721.6n ±  1%       ~ (p=0.525 n=20)
UnionMapStructDecode-4                      1.116µ ±  3%   1.124µ ±  2%       ~ (p=0.457 n=20)
UnionResolvedStructDecode/registered-4      322.1n ±  3%   323.5n ±  5%       ~ (p=0.733 n=20)
UnionResolvedStructDecode/unregistered-4    1.057µ ±  2%   1.065µ ±  2%       ~ (p=0.733 n=20)
CodecBuildDisableCaching-4                  4.386µ ±  4%   4.372µ ±  2%       ~ (p=0.784 n=20)
SchemaParse-4                               49.90µ ±  3%   49.77µ ±  3%       ~ (p=0.904 n=20)
geomean                                     1.465µ         1.464µ        -0.06%

                                │   base.txt    │               head.txt               │
                                │      B/s      │      B/s       vs base               │
ArrayEncode_Int32_1B/n=10-4       91.18Mi ±  2%   91.27Mi ±  1%       ~ (p=0.678 n=20)
ArrayEncode_Int32_1B/n=100-4      461.4Mi ±  1%   465.9Mi ±  2%       ~ (p=0.529 n=20)
ArrayEncode_Int32_1B/n=1000-4     792.2Mi ±  1%   792.0Mi ±  1%       ~ (p=0.883 n=20)
ArrayEncode_Int32_2B/n=10-4       158.1Mi ±  1%   160.1Mi ±  4%       ~ (p=0.429 n=20)
ArrayEncode_Int32_2B/n=100-4      761.7Mi ±  9%   754.5Mi ±  7%       ~ (p=0.904 n=20)
ArrayEncode_Int32_2B/n=1000-4     1.124Gi ± 11%   1.105Gi ±  9%       ~ (p=0.327 n=20)
ArrayEncode_Int32_Wide/n=10-4     244.4Mi ±  3%   246.5Mi ±  1%       ~ (p=0.495 n=20)
ArrayEncode_Int32_Wide/n=100-4    694.1Mi ±  5%   692.9Mi ±  5%       ~ (p=0.414 n=20)
ArrayEncode_Int32_Wide/n=1000-4   811.8Mi ±  9%   800.8Mi ± 10%       ~ (p=0.253 n=20)
ArrayEncode_Int64_1B/n=10-4       93.53Mi ±  1%   93.50Mi ±  1%       ~ (p=0.868 n=20)
ArrayEncode_Int64_1B/n=100-4      472.5Mi ±  3%   466.4Mi ±  2%       ~ (p=0.989 n=20)
ArrayEncode_Int64_1B/n=1000-4     776.7Mi ±  3%   781.4Mi ±  3%       ~ (p=0.640 n=20)
ArrayEncode_Int64_2B/n=10-4       159.2Mi ±  2%   159.1Mi ±  2%       ~ (p=0.764 n=20)
ArrayEncode_Int64_2B/n=100-4      739.1Mi ±  5%   756.9Mi ±  7%       ~ (p=0.414 n=20)
ArrayEncode_Int64_2B/n=1000-4     1.085Gi ±  9%   1.067Gi ±  7%       ~ (p=0.968 n=20)
ArrayEncode_Int64_Wide/n=10-4     406.3Mi ±  3%   406.0Mi ±  2%       ~ (p=0.698 n=20)
ArrayEncode_Int64_Wide/n=100-4    927.3Mi ±  3%   915.3Mi ±  5%       ~ (p=0.429 n=20)
ArrayEncode_Int64_Wide/n=1000-4   1.007Gi ±  3%   1.012Gi ±  3%       ~ (p=0.779 n=20)
ArrayDecode_Int32_1B/n=10-4       38.92Mi ±  4%   39.22Mi ±  2%       ~ (p=0.565 n=20)
ArrayDecode_Int32_1B/n=100-4      258.0Mi ±  3%   256.9Mi ±  3%       ~ (p=0.414 n=20)
ArrayDecode_Int32_1B/n=1000-4     606.4Mi ±  3%   607.5Mi ±  3%       ~ (p=0.820 n=20)
ArrayDecode_Int32_2B/n=10-4       68.20Mi ±  2%   67.51Mi ±  2%       ~ (p=0.820 n=20)
ArrayDecode_Int32_2B/n=100-4      378.3Mi ±  2%   378.8Mi ±  2%       ~ (p=0.925 n=20)
ArrayDecode_Int32_2B/n=1000-4     589.5Mi ±  1%   587.8Mi ±  1%       ~ (p=0.904 n=20)
ArrayDecode_Int32_Wide/n=10-4     122.5Mi ±  4%   121.8Mi ±  2%       ~ (p=0.678 n=20)
ArrayDecode_Int32_Wide/n=100-4    578.5Mi ±  3%   576.4Mi ±  1%       ~ (p=0.758 n=20)
ArrayDecode_Int32_Wide/n=1000-4   724.3Mi ±  1%   730.8Mi ±  2%       ~ (p=0.383 n=20)
ArrayDecode_Int64_1B/n=10-4       37.90Mi ±  3%   38.48Mi ±  3%       ~ (p=0.253 n=20)
ArrayDecode_Int64_1B/n=100-4      249.1Mi ±  2%   249.4Mi ±  3%       ~ (p=0.678 n=20)
ArrayDecode_Int64_1B/n=1000-4     609.2Mi ±  2%   613.3Mi ±  2%       ~ (p=0.738 n=20)
ArrayDecode_Int64_2B/n=10-4       65.88Mi ±  4%   66.05Mi ±  2%       ~ (p=0.862 n=20)
ArrayDecode_Int64_2B/n=100-4      365.8Mi ±  3%   371.2Mi ±  4%       ~ (p=0.738 n=20)
ArrayDecode_Int64_2B/n=1000-4     567.7Mi ±  3%   570.2Mi ±  2%       ~ (p=0.989 n=20)
ArrayDecode_Int64_Wide/n=10-4     215.9Mi ±  3%   211.9Mi ±  4%       ~ (p=0.841 n=20)
ArrayDecode_Int64_Wide/n=100-4    711.3Mi ±  2%   708.0Mi ±  4%       ~ (p=0.383 n=20)
ArrayDecode_Int64_Wide/n=1000-4   827.6Mi ±  2%   824.1Mi ±  1%       ~ (p=0.331 n=20)
ArrayDecode_Float32/n=10-4        137.8Mi ±  3%   137.5Mi ±  2%       ~ (p=0.213 n=20)
ArrayDecode_Float32/n=100-4       998.9Mi ±  2%   990.0Mi ±  4%       ~ (p=0.758 n=20)
ArrayDecode_Float32/n=1000-4      1.907Gi ± 22%   1.914Gi ± 22%       ~ (p=0.989 n=20)
ArrayDecode_Float64/n=10-4        262.5Mi ±  3%   260.0Mi ±  3%       ~ (p=0.758 n=20)
ArrayDecode_Float64/n=100-4       1.706Gi ±  8%   1.776Gi ±  5%       ~ (p=0.046 n=20)
ArrayDecode_Float64/n=1000-4      3.691Gi ± 16%   3.572Gi ± 23%       ~ (p=1.000 n=20)
ArrayDecode_Bool/n=10-4           38.93Mi ±  2%   38.45Mi ±  3%       ~ (p=0.490 n=20)
ArrayDecode_Bool/n=100-4          199.5Mi ±  2%   196.3Mi ±  2%       ~ (p=0.201 n=20)
ArrayDecode_Bool/n=1000-4         344.0Mi ±  2%   338.8Mi ±  3%       ~ (p=0.265 n=20)
ArrayDecode_String/n=10-4         125.9Mi ±  4%   121.8Mi ±  4%       ~ (p=0.211 n=20)
ArrayDecode_String/n=100-4        552.5Mi ±  2%   556.5Mi ±  3%       ~ (p=0.925 n=20)
ArrayDecode_String/n=1000-4       760.9Mi ±  3%   768.9Mi ±  4%       ~ (p=0.738 n=20)
NullableUnionPtrDecode-4          22.15Mi ±  1%   22.26Mi ±  1%       ~ (p=0.240 n=20)
NullableUnionSliceDecode-4        69.10Mi ±  1%   69.59Mi ±  3%       ~ (p=0.654 n=20)
SkipUnionRecordDecode-4           133.0Mi ±  2%   131.9Mi ±  2%       ~ (p=0.899 n=20)
SkipRecursiveUnionDecode-4        84.14Mi ±  1%   85.02Mi ±  1%       ~ (p=0.029 n=20)
RecursiveArrayDecode-4            56.67Mi ±  2%   57.51Mi ±  2%       ~ (p=0.229 n=20)
ResolvedRecordDecode-4            70.06Mi ±  2%   70.83Mi ±  1%       ~ (p=0.659 n=20)
geomean                           307.9Mi         307.7Mi        -0.07%

                                         │     base.txt     │                head.txt                │
                                         │       B/op       │     B/op       vs base                 │
ArrayEncode_Int32_1B/n=10-4                  40.00 ±   0%       40.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=100-4                 136.0 ±   0%       136.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=1000-4              1.148Ki ±   0%     1.148Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=10-4                  48.00 ±   0%       48.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=100-4                 232.0 ±   0%       232.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=1000-4              2.023Ki ±   0%     2.023Ki ±  0%       ~ (p=0.342 n=20)
ArrayEncode_Int32_Wide/n=10-4                72.00 ±   0%       72.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=100-4               440.0 ±   0%       440.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=1000-4            4.023Ki ±   0%     4.023Ki ±  0%       ~ (p=0.502 n=20)
ArrayEncode_Int64_1B/n=10-4                  40.00 ±   0%       40.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=100-4                 136.0 ±   0%       136.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=1000-4              1.148Ki ±   0%     1.148Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=10-4                  48.00 ±   0%       48.00 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=100-4                 232.0 ±   0%       232.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=1000-4              2.023Ki ±   0%     2.023Ki ±  0%       ~ (p=1.000 n=20)
ArrayEncode_Int64_Wide/n=10-4                120.0 ±   0%       120.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=100-4               920.0 ±   0%       920.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=1000-4            8.024Ki ±   0%     8.024Ki ±  0%       ~ (p=0.737 n=20)
ArrayDecode_Int32_1B/n=10-4                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=100-4                 808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=1000-4                808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Int32_2B/n=10-4                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=100-4                 808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=1000-4                809.0 ±   0%       809.0 ±  0%       ~ (p=1.000 n=20)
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
ArrayDecode_Int64_Wide/n=1000-4              818.0 ±   0%       818.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Float32/n=10-4                   808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=100-4                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=1000-4                 809.0 ±   0%       809.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Float64/n=10-4                   808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=100-4                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=1000-4                 810.0 ±   0%       810.0 ±  0%       ~ (p=1.000 n=20)
ArrayDecode_Bool/n=10-4                      808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=100-4                     808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=1000-4                    808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=10-4                  1.789Ki ±   0%     1.789Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=100-4                 1.797Ki ±   0%     1.797Ki ±  0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=1000-4                8.928Ki ±   0%     8.928Ki ±  0%       ~ (p=0.541 n=20)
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
EnumArrayTextMarshalerEncode/1000-4        4.276Ki ±   0%     4.277Ki ±  0%       ~ (p=0.491 n=20)
EnumEncode/symbols=3/index=0-4               17.00 ±   0%       17.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=3/index=2-4               17.00 ±   0%       17.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=0-4             17.00 ±   0%       17.00 ±  0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=99-4            18.00 ±   0%       18.00 ±  0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/10-4                642.0 ±   0%       642.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/100-4             4.882Ki ±   0%     4.882Ki ±  0%       ~ (p=0.713 n=20)
MapTextUnmarshalerDecode/1000-4            96.81Ki ±   0%     96.81Ki ±  0%       ~ (p=0.556 n=20)
MapTextMarshalerEncode/10-4                  344.0 ±   0%       344.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/100-4               1.430Ki ±   0%     1.430Ki ±  0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/1000-4              14.08Ki ±   0%     14.08Ki ±  0%  -0.02% (p=0.005 n=20)
MapTimeKeyEncode/10-4                        440.0 ±   0%       440.0 ±  0%       ~ (p=1.000 n=20) ¹
MapTimeKeyEncode/100-4                     2.463Ki ±   0%     2.463Ki ±  0%       ~ (p=0.934 n=20)
MapTimeKeyEncode/1000-4                    24.52Ki ±   0%     24.51Ki ±  0%       ~ (p=0.441 n=20)
SuperheroDecode-4                            47.00 ±   0%       47.00 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroEncode-4                            112.0 ±   0%       112.0 ±  0%       ~ (p=1.000 n=20) ¹
PartialSuperheroDecode-4                     9.000 ±   0%       9.000 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroGenericDecode-4                   1.992Ki ±   0%     1.992Ki ±  0%       ~ (p=1.000 n=20) ¹
SuperheroReadNext-4                        1.624Ki ±   0%     1.624Ki ±  0%       ~ (p=1.000 n=20) ¹
SuperheroGenericEncode-4                     112.0 ±   0%       112.0 ±  0%       ~ (p=1.000 n=20) ¹
SuperheroWriteFlush-4                        0.000 ±   0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
MapDecode/n=10-4                           2.718Ki ±   0%     2.718Ki ±  0%       ~ (p=1.000 n=20)
MapDecode/n=50-4                           11.24Ki ±   0%     11.24Ki ±  0%       ~ (p=0.661 n=20)
MapDecode/n=200-4                          54.63Ki ±   0%     54.63Ki ±  0%       ~ (p=0.271 n=20)
MapGenericDecode/n=10-4                    7.734Ki ±   0%     7.734Ki ±  0%       ~ (p=1.000 n=20) ¹
MapGenericDecode/n=50-4                    34.13Ki ±   0%     34.13Ki ±  0%       ~ (p=0.752 n=20)
MapGenericDecode/n=200-4                   149.5Ki ±   0%     149.5Ki ±  0%       ~ (p=0.624 n=20)
DecodeSlabSize/128-4                       3.127Ki ±   0%     3.127Ki ±  0%       ~ (p=1.000 n=20)
DecodeSlabSize/512-4                       2.634Ki ±   0%     2.634Ki ±  0%       ~ (p=0.661 n=20)
DecodeSlabSize/1024-4                      2.566Ki ±   0%     2.566Ki ±  0%       ~ (p=1.000 n=20)
DecodeSlabSize/4096-4                      2.559Ki ±   0%     2.559Ki ±  0%       ~ (p=0.748 n=20)
EncodeWriteBufSize/128-4                     2.000 ±   0%       2.000 ±  0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/512-4                     1.000 ± 100%       1.500 ± 33%       ~ (p=1.000 n=20)
EncodeWriteBufSize/1024-4                    1.000 ± 100%       1.000 ±  0%       ~ (p=0.501 n=20)
EncodeWriteBufSize/4096-4                    0.000 ±   0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/128-4                    4.072Ki ±   0%     4.072Ki ±  0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/512-4                    3.915Ki ±   0%     3.915Ki ±  0%       ~ (p=0.716 n=20)
DecodeReadBufSize/1024-4                   4.321Ki ±   0%     4.321Ki ±  0%       ~ (p=0.182 n=20)
DecodeReadBufSize/4096-4                   7.290Ki ±   0%     7.290Ki ±  0%       ~ (p=0.514 n=20)
NullableUnionPtrDecode-4                     0.000 ±   0%       0.000 ±  0%       ~ (p=1.000 n=20) ¹
NullableUnionSliceDecode-4                   5.000 ±   0%       5.000 ±  0%       ~ (p=1.000 n=20) ¹
SkipUnionRecordDecode-4                      2.000 ±   0%       2.000 ±  0%       ~ (p=1.000 n=20) ¹
SkipRecursiveUnionDecode-4                   2.000 ±   0%       2.000 ±  0%       ~ (p=1.000 n=20) ¹
RecursiveRecordDecode-4                    1.562Ki ±   0%     1.562Ki ±  0%       ~ (p=1.000 n=20) ¹
RecursiveArrayDecode-4                     11.38Ki ±   0%     11.38Ki ±  0%       ~ (p=1.000 n=20)
ResolvedRecordDecode-4                       3.000 ±  33%       3.000 ± 33%       ~ (p=1.000 n=20)
RecursiveReadNext-4                        721.6Ki ±   0%     721.6Ki ±  0%       ~ (p=0.803 n=20)
LargeBlockDecode/long_array-4              784.1Ki ±   0%     784.1Ki ±  0%       ~ (p=0.468 n=20)
LargeBlockDecode/record_array-4            2.289Mi ±   0%     2.289Mi ±  0%       ~ (p=0.489 n=20)
LargeBlockDecode/generic_array-4           2.295Mi ±   0%     2.295Mi ±  0%       ~ (p=0.268 n=20)
LargeBlockDecode/map-4                     4.564Mi ±   0%     4.564Mi ±  0%       ~ (p=0.825 n=20)
UnionConverterEncoderBuild/2-4             8.431Ki ±   0%     8.427Ki ±  0%       ~ (p=0.228 n=20)
UnionConverterEncoderBuild/32-4            8.432Ki ±   0%     8.433Ki ±  0%       ~ (p=0.577 n=20)
UnionGenericDecode-4                       1.249Ki ±   0%     1.249Ki ±  0%       ~ (p=1.000 n=20) ¹
UnionGenericEncode-4                         24.00 ±   0%       24.00 ±  0%       ~ (p=1.000 n=20) ¹
UnionMapStructDecode-4                       911.0 ±   0%       911.0 ±  0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/registered-4       111.0 ±   0%       111.0 ±  0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/unregistered-4     895.0 ±   0%       895.0 ±  0%       ~ (p=1.000 n=20) ¹
CodecBuildDisableCaching-4                 3.767Ki ±   0%     3.767Ki ±  0%       ~ (p=1.000 n=20) ¹
SchemaParse-4                              39.94Ki ±   0%     39.94Ki ±  0%       ~ (p=0.513 n=20)
geomean                                                   ²                  +0.34%                ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                         │    base.txt    │               head.txt               │
                                         │   allocs/op    │  allocs/op   vs base                 │
ArrayEncode_Int32_1B/n=10-4                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=100-4                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_1B/n=1000-4               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=10-4                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=100-4                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_2B/n=1000-4               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=10-4               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=100-4              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int32_Wide/n=1000-4             2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=10-4                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=100-4                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_1B/n=1000-4               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=10-4                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=100-4                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_2B/n=1000-4               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=10-4               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=100-4              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayEncode_Int64_Wide/n=1000-4             2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=10-4                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=100-4                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_1B/n=1000-4               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=10-4                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=100-4                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_2B/n=1000-4               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=10-4               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=100-4              4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int32_Wide/n=1000-4             4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=10-4                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=100-4                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_1B/n=1000-4               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=10-4                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=100-4                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_2B/n=1000-4               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=10-4               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=100-4              4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Int64_Wide/n=1000-4             4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=10-4                  4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=100-4                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float32/n=1000-4                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=10-4                  4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=100-4                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Float64/n=1000-4                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=10-4                     4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=100-4                    4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_Bool/n=1000-4                   4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=10-4                   5.000 ±  0%      5.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=100-4                  6.000 ±  0%      6.000 ± 0%       ~ (p=1.000 n=20) ¹
ArrayDecode_String/n=1000-4                 27.00 ±  0%      27.00 ± 0%       ~ (p=1.000 n=20) ¹
UnionMapEncode/long-4                       1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
UnionMapEncode/string-4                     1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
TypeConvertersDecode/hit-4                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
TypeConvertersDecode/miss-4                 0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
GenericDecodeWithConverter-4                8.000 ±  0%      8.000 ± 0%       ~ (p=1.000 n=20) ¹
NullableUnionConverterDecode/ptr-4          3.000 ±  0%      3.000 ± 0%       ~ (p=1.000 n=20) ¹
NullableUnionConverterDecode/slice-4        2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
EmbeddedValDecode-4                         0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
EmbeddedPtrDecode-4                         0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
EmbeddedValEncode-4                         1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
EmbeddedPtrEncode-4                         1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/10-4           12.00 ±  0%      12.00 ± 0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/100-4          102.0 ±  0%      102.0 ± 0%       ~ (p=1.000 n=20) ¹
EnumArrayTextMarshalerEncode/1000-4        1.002k ±  0%     1.002k ± 0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=3/index=0-4              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=3/index=2-4              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=0-4            2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
EnumEncode/symbols=100/index=99-4           2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/10-4               36.00 ±  0%      36.00 ± 0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/100-4              306.0 ±  0%      306.0 ± 0%       ~ (p=1.000 n=20) ¹
MapTextUnmarshalerDecode/1000-4            3.019k ±  0%     3.019k ± 0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/10-4                 14.00 ±  0%      14.00 ± 0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/100-4                104.0 ±  0%      104.0 ± 0%       ~ (p=1.000 n=20) ¹
MapTextMarshalerEncode/1000-4              1.004k ±  0%     1.004k ± 0%       ~ (p=1.000 n=20) ¹
MapTimeKeyEncode/10-4                       4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
MapTimeKeyEncode/100-4                      4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
MapTimeKeyEncode/1000-4                     4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=20) ¹
SuperheroDecode-4                           0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
SuperheroEncode-4                           1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
PartialSuperheroDecode-4                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
SuperheroGenericDecode-4                    60.00 ±  0%      60.00 ± 0%       ~ (p=1.000 n=20) ¹
SuperheroReadNext-4                         28.00 ±  0%      28.00 ± 0%       ~ (p=1.000 n=20) ¹
SuperheroGenericEncode-4                    1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
SuperheroWriteFlush-4                       0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
MapDecode/n=10-4                            56.00 ±  0%      56.00 ± 0%       ~ (p=1.000 n=20) ¹
MapDecode/n=50-4                            218.0 ±  0%      218.0 ± 0%       ~ (p=1.000 n=20) ¹
MapDecode/n=200-4                           830.0 ±  0%      830.0 ± 0%       ~ (p=1.000 n=20) ¹
MapGenericDecode/n=10-4                     176.0 ±  0%      176.0 ± 0%       ~ (p=1.000 n=20) ¹
MapGenericDecode/n=50-4                     778.0 ±  0%      778.0 ± 0%       ~ (p=1.000 n=20) ¹
MapGenericDecode/n=200-4                   3.040k ±  0%     3.040k ± 0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/128-4                        25.00 ±  0%      25.00 ± 0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/512-4                        5.000 ±  0%      5.000 ± 0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/1024-4                       2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
DecodeSlabSize/4096-4                       0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/128-4                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/512-4                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/1024-4                   0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
EncodeWriteBufSize/4096-4                   0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/128-4                     28.00 ±  0%      28.00 ± 0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/512-4                     11.00 ±  0%      11.00 ± 0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/1024-4                    8.000 ±  0%      8.000 ± 0%       ~ (p=1.000 n=20) ¹
DecodeReadBufSize/4096-4                    7.000 ±  0%      7.000 ± 0%       ~ (p=1.000 n=20) ¹
NullableUnionPtrDecode-4                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
NullableUnionSliceDecode-4                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
SkipUnionRecordDecode-4                     0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
SkipRecursiveUnionDecode-4                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
RecursiveRecordDecode-4                     100.0 ±  0%      100.0 ± 0%       ~ (p=1.000 n=20) ¹
RecursiveArrayDecode-4                      122.0 ±  0%      122.0 ± 0%       ~ (p=1.000 n=20) ¹
ResolvedRecordDecode-4                      0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=20) ¹
RecursiveReadNext-4                        4.398k ±  0%     4.398k ± 0%       ~ (p=1.000 n=20) ¹
LargeBlockDecode/long_array-4               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=20) ¹
LargeBlockDecode/record_array-4             6.000 ± 17%      6.000 ± 0%       ~ (p=0.265 n=20)
LargeBlockDecode/generic_array-4           100.0k ±  0%     100.0k ± 0%       ~ (p=0.605 n=20)
LargeBlockDecode/map-4                     100.8k ±  0%     100.7k ± 0%       ~ (p=0.952 n=20)
UnionConverterEncoderBuild/2-4              201.0 ±  0%      201.0 ± 0%       ~ (p=1.000 n=20)
UnionConverterEncoderBuild/32-4             201.0 ±  0%      201.0 ± 0%       ~ (p=1.000 n=20)
UnionGenericDecode-4                        24.00 ±  0%      24.00 ± 0%       ~ (p=1.000 n=20) ¹
UnionGenericEncode-4                        1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=20) ¹
UnionMapStructDecode-4                      19.00 ±  0%      19.00 ± 0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/registered-4      3.000 ±  0%      3.000 ± 0%       ~ (p=1.000 n=20) ¹
UnionResolvedStructDecode/unregistered-4    17.00 ±  0%      17.00 ± 0%       ~ (p=1.000 n=20) ¹
CodecBuildDisableCaching-4                  70.00 ±  0%      70.00 ± 0%       ~ (p=1.000 n=20) ¹
SchemaParse-4                               738.0 ±  0%      738.0 ± 0%       ~ (p=1.000 n=20) ¹
geomean                                                 ²                -0.00%                ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                  │   base.txt   │              head.txt               │
                                  │    sec/op    │    sec/op     vs base               │
DeflateEncode-4                     96.78µ ±  2%   96.10µ ±  1%       ~ (p=0.280 n=20)
ZstdEncodeDecodeLowEntropyLong-4    10.18µ ± 18%   10.52µ ± 20%       ~ (p=0.659 n=20)
ZstdEncodeDecodeHighEntropyLong-4   8.415µ ±  7%   8.300µ ±  4%       ~ (p=0.952 n=20)
geomean                             20.24µ         20.32µ        +0.41%

                                  │   base.txt   │              head.txt               │
                                  │     B/op     │     B/op      vs base               │
DeflateEncode-4                     12.64Ki ± 2%   12.60Ki ± 3%       ~ (p=0.763 n=20)
ZstdEncodeDecodeLowEntropyLong-4    20.96Ki ± 2%   21.03Ki ± 2%       ~ (p=0.941 n=20)
ZstdEncodeDecodeHighEntropyLong-4   32.54Ki ± 1%   32.52Ki ± 0%       ~ (p=0.862 n=20)
geomean                             20.51Ki        20.50Ki       -0.02%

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
Crc64/64KB-4         149.1µ ± 0%   149.2µ ± 0%       ~ (p=0.640 n=20)
Crc64/4KB-4          9.248µ ± 0%   9.252µ ± 0%       ~ (p=0.551 n=20)
Crc64/1KB-4          2.301µ ± 0%   2.300µ ± 0%       ~ (p=0.701 n=20)
Sum/BigEndian-4      9.237µ ± 0%   9.243µ ± 0%       ~ (p=0.402 n=20)
Sum/LittleEndian-4   9.230µ ± 0%   9.237µ ± 0%       ~ (p=0.310 n=20)
geomean              12.20µ        12.21µ       +0.03%

                   │   base.txt   │              head.txt               │
                   │     B/s      │     B/s       vs base               │
Crc64/64KB-4         419.1Mi ± 0%   419.0Mi ± 0%       ~ (p=0.616 n=20)
Crc64/4KB-4          422.4Mi ± 0%   422.2Mi ± 0%       ~ (p=0.542 n=20)
Crc64/1KB-4          424.5Mi ± 0%   424.7Mi ± 0%       ~ (p=0.733 n=20)
Sum/BigEndian-4      422.9Mi ± 0%   422.6Mi ± 0%       ~ (p=0.380 n=20)
Sum/LittleEndian-4   423.2Mi ± 0%   422.9Mi ± 0%       ~ (p=0.351 n=20)
geomean              422.4Mi        422.3Mi       -0.03%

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
EncodeSmall-4          91.07n ± 1%   90.42n ± 1%       ~ (p=0.635 n=20)
EncodeRecord-4         110.4n ± 1%   110.6n ± 2%       ~ (p=0.920 n=20)
AppendEncodeSmall-4    72.80n ± 3%   72.45n ± 3%       ~ (p=0.973 n=20)
AppendEncodeRecord-4   92.98n ± 2%   93.22n ± 2%       ~ (p=0.394 n=20)
geomean                90.84n        90.66n       -0.19%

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
