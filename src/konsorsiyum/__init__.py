"""DLM-Gate v1: bankalar arası dolandırıcılık konsorsiyumu.

Üç banka düğümü ve bir koordinatör ayrı süreçlerdir, birbirleriyle HTTP üzerinden konuşur.
Her banka kendi verisini ve kendi bit bütçesi defterini tutar; dışarı çıkan her cevap kendi
kapısından (src.core.gate_fsm.GateFSM) geçer. Koordinatör yalnızca birleşik kararı görür.
"""
