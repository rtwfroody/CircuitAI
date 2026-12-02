/*
 * GameAttribute.cpp
 *
 *  Created on: Aug 12, 2014
 *      Author: rlcevg
 */

#include "util/GameAttribute.h"
#include "util/Utils.h"
#include "CircuitAI.h"

namespace circuit {

using namespace springai;

CGameAttribute::CGameAttribute()
		: isInitialized(false)
		, isGameEnd(false)
{
}

CGameAttribute::~CGameAttribute()
{
}

void CGameAttribute::Init(unsigned int seed)
{
	srand(seed);
	isInitialized = true;
}

void CGameAttribute::SetGameEnd(bool value)
{
	if (isGameEnd == value) {
		return;
	}

	if (value) {
		for (auto& kv : circuits) {
			kv.second->NotifyGameEnd();
		}
	}
	isGameEnd = value;
}

void CGameAttribute::RegisterAI(CCircuitAI* circuit)
{
	circuits[circuit->GetSkirmishAIId()] = circuit;
}

void CGameAttribute::UnregisterAI(CCircuitAI* circuit)
{
	circuits.erase(circuit->GetSkirmishAIId());
}

} // namespace circuit
