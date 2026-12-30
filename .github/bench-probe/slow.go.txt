package avro

var probeSink uint64

func probeSlow() { probeSink = probeSink*6364136223846793005 + 1442695040888963407 }
