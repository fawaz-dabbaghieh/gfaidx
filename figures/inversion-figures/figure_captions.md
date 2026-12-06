# Supplementary figures: heterozygous inversions from Porubsky et al. (2023)

Panels of each figure, from the files in its folder (`<inversion>_<sample>_hap<1|2>_<graph|structure>.{svg,png}`):

| Panel | File |
|---|---|
| a | `..._hap1_graph` |
| b | `..._hap1_structure` |
| c | `..._hap2_graph` |
| d | `..._hap2_structure` |

---

**Supplementary Figure S1. A heterozygous 28.9 kb inversion at chr6:143.05 Mb in HG02818, shown in the graph view and the Structure view.**
Porubsky et al. (2023) report the inversion at T2T-CHM13 chr6:143,053,627–143,082,508 (Table S1; called by PAV, SSEQAUTO and Bionano). HG02818 is heterozygous for it (0|1): haplotype 2 carries it and haplotype 1 does not. Shown is the subgraph of the HPRC release 2 Minigraph-Cactus graph (CHM13-based, v2.1) that covers CHM13 chr6:143,010,000–143,130,000.

**(a, c)** Force-directed layout of the subgraph, the same in both panels.
- Two paths are drawn as coloured lines along the edges they traverse, with arrowheads showing their direction: CHM13 (CHM13#0#chr6, red) and one haplotype of HG02818 (cyan). That is HG02818#1#JAHEOS020000052.1 in a and HG02818#2#JAHEOR020000008.1 in c.
- The haplotype is followed: nodes it does not walk are faded, and nodes it walks in the orientation opposite to CHM13 are hatched.
- Haplotype 1 walks the loop at the top right in the same orientation as CHM13 (a). Haplotype 2 walks it reversed, so it is hatched (c).
- Nodes are drawn in one colour (no annotated genes in the region).

**(b, d)** Structure view of the same subgraph, with CHM13 as the reference.
- The top row is CHM13, coloured by reference position (colour bar).
- Each row below it is a structure: a group of haplotypes whose synteny blocks match in order, orientation and reference span. ×N gives the number of haplotypes, and the name is one of them.
- Blocks above a row's line are in the reference's orientation. Blocks below it, hatched, are inverted.
- Ribbons join the matching parts of neighbouring rows and cross over an inverted block.
- The searched haplotype (orange) is drawn as its own row under its structure. HG02818#1 belongs to the 441 haplotypes collinear with CHM13 (b). HG02818#2 belongs to the 22 haplotypes whose middle block is inverted (d).
- Synteny blocks were computed with halSynteny (Krasheninnikova et al. 2020): minimum block 5 kb, maximum gap 5 kb.

---

**Supplementary Figure S2. A heterozygous 52.1 kb inversion at chr13:62.94 Mb in NA19036.**
Porubsky et al. (2023) report the inversion at T2T-CHM13 chr13:62,938,669–62,990,765 (called by PAV, SSEQAUTO and Bionano). NA19036 is heterozygous for it (0|1): haplotype 2 carries it. Shown is the subgraph covering CHM13 chr13:62,890,000–63,040,000. Panels and marks are as in Supplementary Figure S1.

**(a, c)** CHM13 is red. NA19036#1#JBHIJM010000041.1 (a) and NA19036#2#JBHIJN010000008.1 (c) are magenta and followed.
- Haplotype 2 walks the lower-left loop reversed relative to CHM13 (hatched in c). Haplotype 1 walks it in the same orientation (a).
- Nodes on CHM13 genes are coloured from the gene's 5′ to 3′ end, with exons darker than introns; other nodes are grey. The one gene here, LOC112267897, lies inside the inversion.

**(b, d)** The region has seven structures.
- NA19036#1 belongs to the 385 haplotypes collinear with CHM13 (b).
- NA19036#2 belongs to a structure of 62 haplotypes carrying the inverted block (hatched, d).

---

**Supplementary Figure S3. A heterozygous 101.3 kb inversion at chr7:54.38 Mb in HG03486.**
Porubsky et al. (2023) report the inversion at T2T-CHM13 chr7:54,382,131–54,483,389 (called by PAV, SSEQAUTO and Bionano). HG03486 is heterozygous for it (0|1): haplotype 2 carries it. Shown is the subgraph covering CHM13 chr7:54,330,000–54,540,000. Panels and marks are as in Supplementary Figure S1.

**(a, c)** CHM13 is red. HG03486#1#CM091975.1 (a) and HG03486#2#CM091961.1 (c) are blue and followed.
- Haplotype 2 walks the large loop on the left reversed relative to CHM13 (hatched in c). Haplotype 1 walks it in the same orientation (a).
- Nodes are drawn in one colour (no annotated genes in the region).

**(b, d)** The region has three structures.
- HG03486#1 belongs to the 213 haplotypes collinear with CHM13 (b).
- HG03486#2 belongs to the 243 haplotypes whose middle block is inverted (d).

---

**Supplementary Figure S4. A heterozygous 16.2 kb inversion in the histone gene cluster at chr1:148.96 Mb in HG00733.**
Porubsky et al. (2023) report the inversion at T2T-CHM13 chr1:148,962,276–148,978,451 (called by PAV and SSEQAUTO). It spans the histone genes H3C14, H2AC18, H2AC19 and H3C15. HG00733 is heterozygous for it (1|0): haplotype 1 carries it. Shown is the subgraph covering CHM13 chr1:148,930,000–149,010,000. Panels and marks are as in Supplementary Figure S1.

**(a, c)** CHM13 is red. HG00733#1#JAHEPQ020000006.1 (a) and HG00733#2#JAHEPP020000012.1 (c) are yellow and followed.
- Haplotype 1 walks the small loop at the upper left reversed relative to CHM13 (hatched in a). Haplotype 2 walks it in the same orientation (c).
- Nodes are coloured by gene, as in Supplementary Figure S2. H2BC21, at the right end, is cut off by the edge of the subgraph.

**(b, d)** The region has seven structures.
- HG00733#1 belongs to the 251 haplotypes whose middle block is inverted (b).
- HG00733#2 belongs to the 206 haplotypes collinear with CHM13 (d).
- The gene track above the reference shows the histone genes on CHM13.

---

**Supplementary Figure S5. A heterozygous 6.5 kb inversion at chr10:37.14 Mb in HG02818.**
Porubsky et al. (2023) report the inversion at T2T-CHM13 chr10:37,136,967–37,143,469 (called by PAV and SSEQAUTO). HG02818 is heterozygous for it (0|1): haplotype 2 carries it. Shown is the subgraph covering CHM13 chr10:37,110,000–37,170,000. Panels and marks are as in Supplementary Figure S1.

**(a, c)** CHM13 is red. HG02818#1#JAHEOS020000010.1 (a) and HG02818#2#CM091991.1 (c) are cyan and followed.
- Haplotype 2 walks the small loop at the top right reversed relative to CHM13 (hatched in c). Haplotype 1 walks it in the same orientation (a).
- Nodes are coloured by gene, as in Supplementary Figure S2. ANKRD30A starts after the inversion and is cut off by the edge of the subgraph.

**(b, d)** The region has three structures.
- HG02818#1 belongs to the 250 haplotypes collinear with CHM13 (b).
- HG02818#2 belongs to the 212 haplotypes whose middle block is inverted (d).

---

**References**

Porubsky D, et al. Inversion polymorphism in a complete human genome assembly. *Genome Biology* 24, 100 (2023). doi:10.1186/s13059-023-02919-8

Krasheninnikova K, Diekhans M, Armstrong J, Dievskii A, Paten B, O'Brien S. halSynteny: a fast, easy-to-use conserved synteny block construction method for multiple whole-genome alignments. *GigaScience* 9(6), giaa047 (2020). doi:10.1093/gigascience/giaa047
