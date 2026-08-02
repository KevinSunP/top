#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include <doca_comch.h>
#include <doca_dev.h>
#include <doca_dma.h>
#include <doca_error.h>
struct suggestion_counts {
	unsigned int host_candidates;
	unsigned int dpu_candidates;
};

static const char *
yesno(bool value)
{
	return value ? "yes" : "no";
}

static bool
dev_cap_supported(doca_error_t result)
{
	return result == DOCA_SUCCESS;
}

static void
copy_or_dash(char *dst, size_t dst_len, const char *src)
{
	if (src == NULL || src[0] == '\0')
		src = "-";
	snprintf(dst, dst_len, "%s", src);
}

static void
query_dev_pci(const struct doca_devinfo *devinfo, char *buf, size_t len)
{
	doca_error_t result;

	result = doca_devinfo_get_pci_addr_str(devinfo, buf);
	if (result != DOCA_SUCCESS)
		copy_or_dash(buf, len, "-");
}

static void
query_dev_ibdev(const struct doca_devinfo *devinfo, char *buf, size_t len)
{
	doca_error_t result;

	result = doca_devinfo_get_ibdev_name(devinfo, buf, (uint32_t)len);
	if (result != DOCA_SUCCESS)
		copy_or_dash(buf, len, "-");
}

static void
query_dev_iface(const struct doca_devinfo *devinfo, char *buf, size_t len)
{
	doca_error_t result;

	result = doca_devinfo_get_iface_name(devinfo, buf, (uint32_t)len);
	if (result != DOCA_SUCCESS)
		copy_or_dash(buf, len, "-");
}

static void
query_rep_pci(const struct doca_devinfo_rep *rep, char *buf, size_t len)
{
	doca_error_t result;

	result = doca_devinfo_rep_get_pci_addr_str(rep, buf);
	if (result != DOCA_SUCCESS)
		copy_or_dash(buf, len, "-");
}

static void
query_rep_vuid(const struct doca_devinfo_rep *rep, char *buf, size_t len)
{
	doca_error_t result;

	result = doca_devinfo_rep_get_vuid(rep, buf, (uint32_t)len);
	if (result != DOCA_SUCCESS)
		copy_or_dash(buf, len, "-");
}

static const char *
rep_type_str(const struct doca_devinfo_rep *rep)
{
	enum doca_pci_func_type func_type;

	if (doca_devinfo_rep_get_pci_func_type(rep, &func_type) != DOCA_SUCCESS)
		return "?";

	switch (func_type) {
	case DOCA_PCI_FUNC_TYPE_PF:
		return "PF";
	case DOCA_PCI_FUNC_TYPE_VF:
		return "VF";
	case DOCA_PCI_FUNC_TYPE_SF:
		return "SF";
	default:
		return "?";
	}
}

static void
enumerate_representors(struct doca_devinfo *devinfo, const char *dev_pci, bool dma_supported,
		       bool comch_server_supported, enum doca_devinfo_rep_filter filter,
		       struct suggestion_counts *counts)
{
	struct doca_dev *dev = NULL;
	struct doca_devinfo_rep **rep_list = NULL;
	uint32_t nb_reps = 0;
	doca_error_t result;
	uint32_t i;

	result = doca_dev_open(devinfo, &dev);
	if (result != DOCA_SUCCESS) {
		printf("  net-representors: unable to open parent device (%s)\n",
		       doca_error_get_descr(result));
		return;
	}

	result = doca_devinfo_rep_create_list(dev, filter, &rep_list, &nb_reps);
	if (result != DOCA_SUCCESS) {
		printf("  net-representors: none (%s)\n", doca_error_get_descr(result));
		(void)doca_dev_close(dev);
		return;
	}

	printf("  net-representors (%u):\n", nb_reps);
	for (i = 0; i < nb_reps; ++i) {
		char rep_pci[DOCA_DEVINFO_REP_PCI_ADDR_SIZE] = {};
		char rep_vuid[DOCA_DEVINFO_REP_VUID_SIZE] = {};

		query_rep_pci(rep_list[i], rep_pci, sizeof(rep_pci));
		query_rep_vuid(rep_list[i], rep_vuid, sizeof(rep_vuid));
		printf("    - pci=%s type=%s vuid=%s\n", rep_pci, rep_type_str(rep_list[i]), rep_vuid);

		if (dma_supported && comch_server_supported) {
			++counts->dpu_candidates;
			printf("      DPU candidate: ./wrapper_perf_test --role dpu --cc-dev %s --cc-rep %s --dma-dev %s\n",
			       dev_pci, rep_pci, dev_pci);
		}
	}

	doca_devinfo_rep_destroy_list(rep_list);
	(void)doca_dev_close(dev);
}

static void
inspect_device(struct doca_devinfo *devinfo, struct suggestion_counts *counts)
{
	char pci[DOCA_DEVINFO_PCI_ADDR_SIZE] = {};
	char ibdev[DOCA_DEVINFO_IBDEV_NAME_SIZE] = {};
	char iface[DOCA_DEVINFO_IFACE_NAME_SIZE] = {};
	uint8_t rep_filter_all_supported = 0;
	uint8_t rep_filter_net_supported = 0;
	doca_error_t rep_all_result;
	doca_error_t rep_cap_result;
	bool dma_supported;
	bool comch_client_supported;
	bool comch_server_supported;

	query_dev_pci(devinfo, pci, sizeof(pci));
	query_dev_ibdev(devinfo, ibdev, sizeof(ibdev));
	query_dev_iface(devinfo, iface, sizeof(iface));
	rep_all_result = doca_devinfo_rep_cap_is_filter_all_supported(devinfo, &rep_filter_all_supported);
	rep_cap_result = doca_devinfo_rep_cap_is_filter_net_supported(devinfo, &rep_filter_net_supported);
	dma_supported = dev_cap_supported(doca_dma_cap_task_memcpy_is_supported(devinfo));
	comch_client_supported = dev_cap_supported(doca_comch_cap_client_is_supported(devinfo));
	comch_server_supported = dev_cap_supported(doca_comch_cap_server_is_supported(devinfo));

	printf("device pci=%s ibdev=%s iface=%s dma=%s comch-client=%s comch-server=%s rep-net=%s\n",
	       pci,
	       ibdev,
	       iface,
	       yesno(dma_supported),
	       yesno(comch_client_supported),
	       yesno(comch_server_supported),
	       yesno(rep_cap_result == DOCA_SUCCESS && rep_filter_net_supported != 0));

	if (dma_supported && comch_client_supported) {
		++counts->host_candidates;
		printf("  host candidate: ./wrapper_perf_test --role host --cc-dev %s --dma-dev %s\n",
		       pci, pci);
	}

	if (rep_cap_result == DOCA_SUCCESS && rep_filter_net_supported != 0)
		enumerate_representors(devinfo, pci, dma_supported, comch_server_supported,
				      DOCA_DEVINFO_REP_FILTER_NET, counts);
	else if (rep_all_result == DOCA_SUCCESS && rep_filter_all_supported != 0)
		enumerate_representors(devinfo, pci, dma_supported, comch_server_supported,
				      DOCA_DEVINFO_REP_FILTER_ALL, counts);
}

int
main(void)
{
	struct doca_devinfo **dev_list = NULL;
	uint32_t nb_devs = 0;
	struct suggestion_counts counts = {0};
	doca_error_t result;
	uint32_t i;

	result = doca_devinfo_create_list(&dev_list, &nb_devs);
	if (result != DOCA_SUCCESS) {
		fprintf(stderr, "Failed to enumerate DOCA devices: %s\n", doca_error_get_descr(result));
		return 1;
	}

	printf("DOCA device discovery for wrapper_perf_test\n");
	printf("Fields:\n");
	printf("  dma         device supports DOCA DMA memcpy\n");
	printf("  comch-*     device supports DOCA Comm Channel client/server\n");
	printf("  rep-net     device can enumerate net representors (typically DPU side)\n");
	printf("\n");

	if (nb_devs == 0) {
		printf("No DOCA devices found.\n");
		(void)doca_devinfo_destroy_list(dev_list);
		return 1;
	}

	for (i = 0; i < nb_devs; ++i) {
		inspect_device(dev_list[i], &counts);
		if (i + 1 != nb_devs)
			printf("\n");
	}

	printf("\nSummary: host_candidates=%u dpu_candidates=%u\n",
	       counts.host_candidates, counts.dpu_candidates);
	if (counts.host_candidates == 0)
		printf("No host-side candidates found for `wrapper_perf_test`.\n");
	if (counts.dpu_candidates == 0)
		printf("No DPU-side `(device, representor)` candidates found for `wrapper_perf_test`.\n");

	result = doca_devinfo_destroy_list(dev_list);
	if (result != DOCA_SUCCESS) {
		fprintf(stderr, "Failed to destroy DOCA device list: %s\n", doca_error_get_descr(result));
		return 1;
	}

	return 0;
}
