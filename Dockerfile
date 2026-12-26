FROM scratch
COPY --chmod=0444 bin/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --chmod=0555 bin/scaletozero bin/compute_ctl bin/object-worker /
USER 65532:65532
ENTRYPOINT ["/scaletozero"]
