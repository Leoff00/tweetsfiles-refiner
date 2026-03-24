TF := terraform
dup := docker-compose up

tf-plan: 
	$(TF) -chdir=infra/terraform/ plan

tf-apply:
	$(TF) -chdir=infra/terraform/ apply --auto-approve

run-tf: tf-plan tf-apply

deploy-infra: 
	$(dup) --build -d

file-uploader:
	go run ./fileuploader

file-refiner:
	go run ./filerefiner

file-metadata:
	go run ./filemetadata

run-infra: deploy-infra run-tf

run-app: 
	make file-uploader \ 
	make file-refiner \ 
	make file-metadata

.PHONY: deploy-infra tf-plan tf-apply run-infra run-app
