# create
go run main.go -base "./hydfs_data" create -file "./user/alice/data.txt"

# append
go run main.go append -file "./user/alice/data.txt" -data "hello" -base "./hydfs_data"

# get
go run main.go get -file "./user/alice/data.txt" -base "./hydfs_data"
