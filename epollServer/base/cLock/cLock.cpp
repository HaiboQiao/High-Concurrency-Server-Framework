#include "cLock.h"

Clock::Clock(pthread_mutex_t* pMutex) : m_pMutex(pMutex) {
	pthread_mutex_lock(m_pMutex);	// ¼ÓËø
};

Clock::~Clock() {
	pthread_mutex_unlock(m_pMutex);	// ½âËø
};