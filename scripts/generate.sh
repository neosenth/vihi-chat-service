#!/bin/bash
cd backend/proto
buf generate .
cd ../..
cd frontend
buf generate .
cd ..
echo "✅ Protobuf code generated!"
